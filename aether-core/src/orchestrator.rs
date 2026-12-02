//! Durable A2A workflow planner and scheduler.
use crate::a2a_client::{
    A2aClient, A2aError, Message, NodeOutput, NodeValue, Part, SendMessageRequest, SendOutcome,
    Task, TaskState,
};
use crate::card_registry::{CardRegistry, ResolvedInterface};
use crate::execution_store::{
    AttemptOwner, AttemptScope, DeliveryState, ExecutionRecord, ExecutionStatus,
};
use crate::resume::{GateDecisionInput, GateIdentity, GateKey, GateRecord, GateRequest};
use crate::workflow::ProgrammaticWorkflow;
use crate::{AetherError, DagNode, DagSpec, ExecutionStore, Outcome};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::task::JoinSet;
use uuid::Uuid;

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const LEASE_SECS: i64 = 90;

#[derive(serde::Serialize, serde::Deserialize)]
struct ProgrammaticWorkflowRecord {
    kind: String,
    dag: DagSpec,
}

fn programmatic_spec(dag: &DagSpec) -> String {
    serde_json::to_string(&ProgrammaticWorkflowRecord {
        kind: "programmatic".into(),
        dag: dag.clone(),
    })
    .unwrap_or_default()
}

#[derive(Clone)]
pub struct Orchestrator {
    registry: CardRegistry,
    execution_store: ExecutionStore,
    credentials: HashMap<String, String>,
    node_policies: HashMap<String, NodeExecutionPolicy>,
    max_concurrency: usize,
}

#[derive(Debug, Clone, Default)]
pub struct NodeExecutionPolicy {
    pub retries: usize,
    pub fallback_agent: Option<String>,
}

impl Orchestrator {
    pub fn new(registry: CardRegistry, execution_store: ExecutionStore) -> Self {
        Self {
            registry,
            execution_store,
            credentials: HashMap::new(),
            node_policies: HashMap::new(),
            max_concurrency: 8,
        }
    }

    /// Inject operator-managed secrets by reference. References are persisted;
    /// token values remain only in this process.
    pub fn with_credentials(mut self, credentials: HashMap<String, String>) -> Self {
        self.credentials = credentials;
        self
    }

    pub fn with_node_policy(
        mut self,
        node_id: impl Into<String>,
        policy: NodeExecutionPolicy,
    ) -> Self {
        self.node_policies.insert(node_id.into(), policy);
        self
    }

    pub fn with_max_concurrency(mut self, maximum: usize) -> Self {
        self.max_concurrency = maximum.max(1);
        self
    }

    /// Load operator-managed reference-to-token mappings from
    /// `AETHER_CREDENTIALS_JSON`, a JSON object whose keys are credential refs.
    pub fn with_env_credentials(mut self) -> Result<Self, AetherError> {
        let Ok(raw) = std::env::var("AETHER_CREDENTIALS_JSON") else {
            return Ok(self);
        };
        self.credentials = serde_json::from_str(&raw).map_err(|e| AetherError::RegistryError {
            message: format!(
                "AETHER_CREDENTIALS_JSON must be an object of credential references: {e}"
            ),
        })?;
        Ok(self)
    }

    pub fn execution_store(&self) -> &ExecutionStore {
        &self.execution_store
    }

    pub async fn submit(&self, goal: Value) -> Outcome {
        self.submit_with_id(Uuid::new_v4(), goal).await
    }

    pub async fn submit_with_id(&self, workflow_id: Uuid, goal: Value) -> Outcome {
        if let Err(error) = self.accept_goal(workflow_id, goal).await {
            return failed("planner", error);
        }
        self.drive_accepted(workflow_id).await
    }

    /// Durably accept a workflow before returning a caller-facing handle.
    pub async fn accept_goal(&self, workflow_id: Uuid, goal: Value) -> Result<(), AetherError> {
        self.execution_store
            .create_planning_execution(&workflow_id.to_string(), &goal.to_string())
            .await
    }

    /// Start or recover an accepted workflow under a fenced driver lease.
    pub async fn drive_accepted(&self, workflow_id: Uuid) -> Outcome {
        let wid = workflow_id.to_string();
        let Some((record, _)) = (match self.execution_store.load_execution(&wid).await {
            Ok(v) => v,
            Err(e) => return failed("", e),
        }) else {
            return failed("", "workflow not found");
        };
        let driver = Uuid::new_v4().to_string();
        if let Err(error) = self.claim(&wid, &driver).await {
            return failed("planner", error);
        }
        let outcome =
            if record.status == ExecutionStatus::Planning || record.workflow_spec.is_empty() {
                let goal = match serde_json::from_str(&record.initial_payload) {
                    Ok(v) => v,
                    Err(e) => return failed("planner", e),
                };
                self.recover_planning(workflow_id, &driver, goal).await
            } else {
                self.recover_claimed(workflow_id, &driver, record).await
            };
        if matches!(&outcome, Outcome::Failed { .. }) {
            if let Ok(Some((current, _))) = self.execution_store.load_execution(&wid).await {
                let uncertain = self
                    .execution_store
                    .list_attempts(&wid)
                    .await
                    .ok()
                    .is_some_and(|attempts| {
                        attempts.iter().any(|attempt| {
                            matches!(
                                attempt.delivery_state,
                                DeliveryState::PossiblySent
                                    | DeliveryState::DeliveryUnknown
                                    | DeliveryState::Accepted
                            )
                        })
                    });
                if current.status == ExecutionStatus::Planning && !uncertain {
                    let error = current
                        .error
                        .as_deref()
                        .unwrap_or("planner failed before remote delivery");
                    let _ = self
                        .execution_store
                        .finish_execution_fenced(
                            &wid,
                            &driver,
                            ExecutionStatus::Failed,
                            None,
                            Some(error),
                        )
                        .await;
                }
            }
        }
        let _ = self.execution_store.release_execution(&wid, &driver).await;
        outcome
    }

    async fn plan_and_run(&self, workflow_id: Uuid, driver: &str, goal: Value) -> Outcome {
        let wid = workflow_id.to_string();
        let target = match self.registry.resolve(None, Some("plan")).await {
            Ok(t) => t,
            Err(e) => return failed("planner", e),
        };
        if let Err(error) = self.validate_data_modes(&target, None, true, true).await {
            return failed("planner", error);
        }
        let request = request(vec![
            Part::text("Return exactly one JSON data part containing the workflow DAG."),
            Part::data(goal.clone()),
        ]);
        let attempt = match self
            .begin(
                &wid,
                driver,
                AttemptScope::Planning,
                target.clone(),
                request,
            )
            .await
        {
            Ok(a) => a,
            Err(e) => return failed("planner", e),
        };
        let result = match self
            .invoke(
                &attempt.target,
                &attempt.outbound,
                &attempt.attempt_id,
                driver,
            )
            .await
        {
            Ok(r) => r,
            Err(InvocationError::Parked) => return Outcome::Suspended { workflow_id },
            Err(InvocationError::Unknown(e)) => return failed("planner", e),
            Err(InvocationError::Failed(e) | InvocationError::Retryable(e)) => {
                return failed("planner", e)
            }
        };
        let dag_value = match result {
            InvocationResult::Direct(value) | InvocationResult::Completed(value) => value,
        };
        self.finish_plan(workflow_id, driver, goal, &attempt.attempt_id, dag_value)
            .await
    }

    async fn recover_planning(&self, workflow_id: Uuid, driver: &str, goal: Value) -> Outcome {
        let wid = workflow_id.to_string();
        let attempts = match self.execution_store.list_attempts(&wid).await {
            Ok(a) => a,
            Err(e) => return failed("planner", e),
        };
        let Some(attempt) = attempts
            .into_iter()
            .rev()
            .find(|a| a.owner.scope == AttemptScope::Planning)
        else {
            return self.plan_and_run(workflow_id, driver, goal).await;
        };
        if let Some(dag) = attempt.output.clone() {
            return self
                .finish_plan(workflow_id, driver, goal, &attempt.attempt_id, dag)
                .await;
        }
        let result = match attempt.delivery_state {
            DeliveryState::Terminal => return failed("planner", attempt.diagnostic.unwrap_or_else(|| "saved planner attempt failed".into())),
            DeliveryState::Accepted if attempt.task_id.is_none() => return failed("planner", format!("planner attempt {} returned a direct result without a task; operator reconciliation is required", attempt.attempt_id)),
            DeliveryState::Accepted | DeliveryState::PossiblySent | DeliveryState::DeliveryUnknown if attempt.task_id.is_some() => {
                let client = match self.client(&attempt.target) { Ok(c) => c, Err(e) => return failed("planner", e) };
                let task_id = attempt.task_id.as_deref().unwrap();
                let task = match client.get_task(&attempt.target.interface, task_id, None).await { Ok(task) => task, Err(error) => return failed("planner", error) };
                match self.poll_task(client, &attempt.target, task, &attempt.attempt_id, driver).await {
                    Ok(result) => result,
                    Err(InvocationError::Parked) => return Outcome::Suspended { workflow_id },
                    Err(InvocationError::Unknown(error) | InvocationError::Failed(error) | InvocationError::Retryable(error)) => return failed("planner", error),
                }
            }
            DeliveryState::Accepted => return failed("planner", "accepted planner attempt has no usable remote task reference"),
            DeliveryState::PossiblySent | DeliveryState::DeliveryUnknown => {
                if !attempt.target.replay_same_message_id { return failed("planner", format!("planner attempt {} has unknown delivery; same-message-ID replay is disabled", attempt.attempt_id)); }
                if attempt.delivery_state == DeliveryState::PossiblySent { let _ = self.execution_store.mark_delivery_unknown(&attempt.attempt_id, driver, "recovered possibly-sent planner attempt").await; }
                if let Err(error) = self.execution_store.rearm_attempt_replay(&attempt.attempt_id, driver).await { return failed("planner", error); }
                match self.invoke(&attempt.target, &attempt.outbound, &attempt.attempt_id, driver).await {
                    Ok(result) => result,
                    Err(InvocationError::Parked) => return Outcome::Suspended { workflow_id },
                    Err(InvocationError::Unknown(error) | InvocationError::Failed(error) | InvocationError::Retryable(error)) => return failed("planner", error),
                }
            }
            DeliveryState::Prepared => match self.invoke(&attempt.target, &attempt.outbound, &attempt.attempt_id, driver).await {
                Ok(result) => result,
                Err(InvocationError::Parked) => return Outcome::Suspended { workflow_id },
                Err(InvocationError::Unknown(error) | InvocationError::Failed(error) | InvocationError::Retryable(error)) => return failed("planner", error),
            },
        };
        let dag = match result {
            InvocationResult::Direct(value) | InvocationResult::Completed(value) => value,
        };
        self.finish_plan(workflow_id, driver, goal, &attempt.attempt_id, dag)
            .await
    }

    async fn finish_plan(
        &self,
        workflow_id: Uuid,
        driver: &str,
        goal: Value,
        attempt_id: &str,
        dag_value: Value,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let dag = match DagSpec::parse(&dag_value).and_then(|dag| {
            dag.validate()?;
            validate_cycles(&dag)?;
            Ok(dag)
        }) {
            Ok(dag) => dag,
            Err(e) => {
                let _ = self
                    .execution_store
                    .record_terminal_failure(attempt_id, driver, &e.to_string(), Some("completed"))
                    .await;
                return failed("planner", e);
            }
        };
        for node in &dag.nodes {
            let resolved = match self
                .registry
                .resolve(node.agent.as_deref(), node.capability.as_deref())
                .await
            {
                Ok(target) => target,
                Err(error) => {
                    let _ = self
                        .execution_store
                        .record_terminal_failure(
                            attempt_id,
                            driver,
                            &error.to_string(),
                            Some("completed"),
                        )
                        .await;
                    return failed(&node.id, error);
                }
            };
            if let Err(error) = self
                .validate_data_modes(&resolved, node.capability.as_deref(), true, false)
                .await
            {
                let _ = self
                    .execution_store
                    .record_terminal_failure(attempt_id, driver, &error, Some("completed"))
                    .await;
                return failed(&node.id, error);
            }
        }
        let nodes: Vec<String> = dag.nodes.iter().map(|n| n.id.clone()).collect();
        let saved_attempt = match self.execution_store.load_attempt(attempt_id).await {
            Ok(Some(attempt)) => attempt,
            Ok(None) => return failed("planner", "planner checkpoint attempt is missing"),
            Err(error) => return failed("planner", error),
        };
        if let Some(saved_output) = &saved_attempt.output {
            if saved_output != &dag_value {
                return failed(
                    "planner",
                    "saved planner output differs from the recovered DAG",
                );
            }
        } else if let Err(error) = self
            .execution_store
            .commit_output(attempt_id, driver, dag_value)
            .await
        {
            return failed("planner", error);
        }
        if let Err(e) = self
            .execution_store
            .activate_workflow(
                &wid,
                &serde_json::to_string(&dag).unwrap_or_default(),
                &nodes,
                driver,
            )
            .await
        {
            return failed("planner", e);
        }
        self.run_dag(workflow_id, driver, &dag, goal, None).await
    }

    /// Submit a programmatic DAG through the same durable A2A invocation path.
    pub async fn submit_programmatic(
        &self,
        workflow_id: Uuid,
        workflow: ProgrammaticWorkflow,
        initial: Value,
    ) -> Outcome {
        if let Err(error) = self.accept_goal(workflow_id, initial.clone()).await {
            return failed("", error);
        }
        let wid = workflow_id.to_string();
        let driver = Uuid::new_v4().to_string();
        if let Err(error) = self.claim(&wid, &driver).await {
            return failed("", error);
        }
        let outcome = async {
            workflow.dag.validate()?;
            validate_cycles(&workflow.dag)?;
            for node in &workflow.dag.nodes {
                let target = self
                    .registry
                    .resolve(node.agent.as_deref(), node.capability.as_deref())
                    .await?;
                self.validate_data_modes(&target, node.capability.as_deref(), true, false)
                    .await
                    .map_err(|message| AetherError::WorkflowError { message })?;
            }
            let ids: Vec<String> = workflow
                .dag
                .nodes
                .iter()
                .map(|node| node.id.clone())
                .collect();
            self.execution_store
                .activate_workflow(&wid, &programmatic_spec(&workflow.dag), &ids, &driver)
                .await?;
            Ok::<_, AetherError>(
                self.run_dag(
                    workflow_id,
                    &driver,
                    &workflow.dag,
                    initial,
                    Some(&workflow),
                )
                .await,
            )
        }
        .await
        .unwrap_or_else(|error| failed("", error));
        let _ = self.execution_store.release_execution(&wid, &driver).await;
        outcome
    }

    async fn run_dag(
        &self,
        workflow_id: Uuid,
        driver: &str,
        dag: &DagSpec,
        initial: Value,
        programmatic: Option<&ProgrammaticWorkflow>,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let mut outputs: BTreeMap<String, Value> = BTreeMap::new();
        loop {
            let Some((_, nodes)) = self
                .execution_store
                .load_execution(&wid)
                .await
                .ok()
                .flatten()
            else {
                return failed("", "workflow disappeared from durable store");
            };
            for node in &nodes {
                if matches!(node.status, crate::NodeStatus::Done) {
                    if let Some(output) = &node.output {
                        if let Ok(value) = serde_json::from_str(output) {
                            outputs.insert(node.node_id.clone(), value);
                        }
                    }
                }
            }
            let skipped: HashSet<String> = nodes
                .iter()
                .filter(|node| matches!(node.status, crate::NodeStatus::Skipped))
                .map(|node| node.node_id.clone())
                .collect();
            let suspended: HashSet<String> = nodes
                .iter()
                .filter(|node| matches!(node.status, crate::NodeStatus::Suspended))
                .map(|node| node.node_id.clone())
                .collect();
            let remaining: Vec<_> = dag
                .nodes
                .iter()
                .filter(|node| !outputs.contains_key(&node.id) && !skipped.contains(&node.id))
                .collect();
            if remaining.is_empty() {
                break;
            }
            let eligible: Vec<_> = remaining
                .iter()
                .copied()
                .filter(|node| {
                    node.depends_on
                        .iter()
                        .all(|dep| outputs.contains_key(dep) || skipped.contains(dep))
                })
                .collect();
            let had_eligible = !eligible.is_empty();
            for node in &eligible {
                let should_skip = node.depends_on.iter().any(|dep| skipped.contains(dep))
                    || (!node.depends_on.is_empty()
                        && programmatic.is_some_and(|workflow| {
                            !node
                                .depends_on
                                .iter()
                                .any(|dep| workflow.edge_enabled(dep, &node.id, &outputs[dep]))
                        }));
                if should_skip {
                    if let Err(error) = self.execution_store.skip_node(&wid, &node.id, driver).await
                    {
                        return failed(&node.id, error);
                    }
                }
            }
            let ready: Vec<_> = eligible
                .into_iter()
                .filter(|node| {
                    !suspended.contains(&node.id)
                        && !skipped.contains(&node.id)
                        && !node.depends_on.iter().any(|dep| skipped.contains(dep))
                        && (node.depends_on.is_empty()
                            || programmatic.is_none_or(|workflow| {
                                node.depends_on
                                    .iter()
                                    .any(|dep| workflow.edge_enabled(dep, &node.id, &outputs[dep]))
                            }))
                })
                .collect();
            if ready.is_empty() {
                if !suspended.is_empty() {
                    let _ = self
                        .execution_store
                        .finish_execution_fenced(
                            &wid,
                            driver,
                            ExecutionStatus::Suspended,
                            None,
                            None,
                        )
                        .await;
                    return Outcome::Suspended { workflow_id };
                }
                if had_eligible {
                    continue;
                }
                return failed(
                    "",
                    "workflow has no ready nodes; dependency graph is cyclic or blocked",
                );
            }
            let mut parked = false;
            let mut dispatch_error = None;
            for batch in ready.chunks(self.max_concurrency) {
                let mut tasks = JoinSet::new();
                for node in batch {
                    let input = if node.depends_on.is_empty() {
                        initial.clone()
                    } else {
                        Value::Object(
                            node.depends_on
                                .iter()
                                .map(|dep| (dep.clone(), outputs[dep].clone()))
                                .collect(),
                        )
                    };
                    let orchestrator = self.clone();
                    let workflow_id_copy = wid.clone();
                    let driver_copy = driver.to_owned();
                    let node_copy = (*node).clone();
                    tasks.spawn(async move {
                        let id = node_copy.id.clone();
                        (
                            id,
                            orchestrator
                                .invoke_node(&workflow_id_copy, &driver_copy, &node_copy, input)
                                .await,
                        )
                    });
                }
                while let Some(joined) = tasks.join_next().await {
                    match joined {
                        Ok((id, Ok(Some(value)))) => {
                            outputs.insert(id, value);
                        }
                        Ok((_id, Ok(None))) => parked = true,
                        Ok((id, Err(error))) => {
                            if dispatch_error.is_none() {
                                dispatch_error = Some((id, error));
                            }
                        }
                        Err(error) => {
                            if dispatch_error.is_none() {
                                dispatch_error = Some((
                                    String::new(),
                                    AetherError::WorkflowError {
                                        message: error.to_string(),
                                    },
                                ));
                            }
                        }
                    }
                }
            }
            if let Some((node, error)) = dispatch_error {
                let _ = self
                    .execution_store
                    .finish_execution_fenced(
                        &wid,
                        driver,
                        ExecutionStatus::Failed,
                        None,
                        Some(&error.to_string()),
                    )
                    .await;
                return failed(&node, error);
            }
            // A parked node only blocks its own dependency chain. Recompute the
            // ready set before suspending so newly-unblocked sibling branches run.
            if parked {
                continue;
            }
        }
        let terminals: HashSet<&str> = dag.terminal_ids().into_iter().collect();
        let result: serde_json::Map<String, Value> = outputs
            .into_iter()
            .filter(|(id, _)| terminals.contains(id.as_str()))
            .collect();
        let value = Value::Object(result);
        let _ = self
            .execution_store
            .finish_execution_fenced(
                &wid,
                driver,
                ExecutionStatus::Succeeded,
                Some(&value.to_string()),
                None,
            )
            .await;
        Outcome::Success(value)
    }

    async fn invoke_node(
        &self,
        wid: &str,
        driver: &str,
        node: &DagNode,
        input: Value,
    ) -> Result<Option<Value>, AetherError> {
        let primary = self
            .registry
            .resolve(node.agent.as_deref(), node.capability.as_deref())
            .await?;
        let policy = self
            .node_policies
            .get(&node.id)
            .cloned()
            .unwrap_or_default();
        let mut primary_attempt = 0usize;
        let mut fallback_used = false;
        let mut last_failure: Option<(String, String)> = None;
        loop {
            let target = if primary_attempt <= policy.retries {
                primary_attempt += 1;
                primary.clone()
            } else if !fallback_used {
                let Some(agent_name) = policy.fallback_agent.as_deref() else {
                    break;
                };
                fallback_used = true;
                self.registry.resolve(Some(agent_name), None).await?
            } else {
                break;
            };
            let outbound = request(vec![
                Part::text(
                    node.instruction
                        .clone()
                        .unwrap_or_else(|| format!("Execute workflow node '{}'.", node.id)),
                ),
                Part::data(input.clone()),
            ]);
            let attempt = self
                .begin(
                    wid,
                    driver,
                    AttemptScope::Node {
                        node_id: node.id.clone(),
                    },
                    target,
                    outbound,
                )
                .await?;
            match self
                .invoke(
                    &attempt.target,
                    &attempt.outbound,
                    &attempt.attempt_id,
                    driver,
                )
                .await
            {
                Ok(InvocationResult::Direct(value) | InvocationResult::Completed(value)) => {
                    self.execution_store
                        .commit_output(&attempt.attempt_id, driver, value.clone())
                        .await?;
                    return Ok(Some(value));
                }
                Err(InvocationError::Parked) => return Ok(None),
                Err(InvocationError::Unknown(error)) => {
                    return Err(AetherError::AgentFailed {
                        node: node.id.clone(),
                        message: error,
                    })
                }
                Err(InvocationError::Retryable(error)) => {
                    last_failure = Some((attempt.attempt_id, error))
                }
                Err(InvocationError::Failed(error)) => {
                    let _ = self
                        .execution_store
                        .record_terminal_failure(
                            &attempt.attempt_id,
                            driver,
                            &error,
                            Some("failed"),
                        )
                        .await;
                    return Err(AetherError::AgentFailed {
                        node: node.id.clone(),
                        message: error,
                    });
                }
            }
        }
        let (attempt_id, error) = last_failure
            .unwrap_or_else(|| (String::new(), "configured attempts were exhausted".into()));
        if !attempt_id.is_empty() {
            let _ = self
                .execution_store
                .record_terminal_failure(&attempt_id, driver, &error, Some("failed"))
                .await;
        }
        Err(AetherError::AgentFailed {
            node: node.id.clone(),
            message: error,
        })
    }

    async fn begin(
        &self,
        wid: &str,
        driver: &str,
        scope: AttemptScope,
        target: ResolvedInterface,
        request: SendMessageRequest,
    ) -> Result<crate::ExecutionAttempt, AetherError> {
        self.execution_store
            .begin_attempt(
                AttemptOwner {
                    workflow_id: wid.into(),
                    driver_id: driver.into(),
                    scope,
                },
                target,
                request,
            )
            .await
    }

    async fn invoke(
        &self,
        target: &ResolvedInterface,
        request: &SendMessageRequest,
        attempt_id: &str,
        driver: &str,
    ) -> Result<InvocationResult, InvocationError> {
        let client = self.client(target).map_err(InvocationError::Failed)?;
        let saved = self
            .execution_store
            .load_attempt(attempt_id)
            .await
            .map_err(|e| InvocationError::Failed(e.to_string()))?
            .ok_or_else(|| InvocationError::Failed("attempt disappeared before dispatch".into()))?;
        match saved.delivery_state {
            DeliveryState::Prepared => self
                .execution_store
                .mark_potentially_sent(attempt_id, driver)
                .await
                .map_err(|e| InvocationError::Failed(e.to_string()))?,
            DeliveryState::PossiblySent => {}
            _ => {
                return Err(InvocationError::Failed(
                    "attempt is not in a sendable state".into(),
                ))
            }
        }
        match client
            .send_message(&target.interface, request.clone())
            .await
        {
            Ok(SendOutcome::Message(message)) => {
                self.execution_store
                    .mark_direct_result_accepted(attempt_id, driver)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                let output = message_output(&message).map_err(InvocationError::Failed)?;
                Ok(InvocationResult::Direct(output))
            }
            Ok(SendOutcome::Task(task)) => {
                self.execution_store
                    .bind_remote(attempt_id, driver, &task.id, &task.context_id)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                self.poll_task(client, target, task, attempt_id, driver)
                    .await
            }
            Err(A2aError::PreSend(error)) => {
                let _ = self
                    .registry
                    .record_transport_failure(&target.registration_id, &error)
                    .await;
                let _ = self
                    .execution_store
                    .record_attempt_terminal(attempt_id, driver, &error, Some("pre_send"))
                    .await;
                Err(InvocationError::Retryable(error))
            }
            Err(A2aError::Rejected { message: error, .. }) => {
                let _ = self
                    .execution_store
                    .record_attempt_terminal(attempt_id, driver, &error, Some("rejected"))
                    .await;
                Err(InvocationError::Retryable(error))
            }
            Err(A2aError::DeliveryUnknown(error)) => {
                let _ = self
                    .execution_store
                    .mark_delivery_unknown(attempt_id, driver, &error)
                    .await;
                Err(InvocationError::Unknown(format!(
                    "delivery unknown for attempt {attempt_id}: {error}"
                )))
            }
            Err(A2aError::Protocol(error)) => {
                let _ = self
                    .execution_store
                    .mark_delivery_unknown(attempt_id, driver, &error)
                    .await;
                Err(InvocationError::Unknown(format!("A2A response could not establish delivery outcome for attempt {attempt_id}: {error}")))
            }
            Err(error) => {
                let text = error.to_string();
                let _ = self
                    .execution_store
                    .mark_delivery_unknown(attempt_id, driver, &text)
                    .await;
                Err(InvocationError::Unknown(text))
            }
        }
    }

    async fn poll_task(
        &self,
        client: A2aClient,
        target: &ResolvedInterface,
        mut task: Task,
        attempt_id: &str,
        driver: &str,
    ) -> Result<InvocationResult, InvocationError> {
        loop {
            match task.status.state {
                TaskState::Completed => {
                    self.execution_store
                        .close_open_gates(attempt_id, driver)
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    self.execution_store
                        .update_remote_state(attempt_id, driver, "completed")
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    let output = task_output(&task).map_err(InvocationError::Failed)?;
                    return Ok(InvocationResult::Completed(output));
                }
                TaskState::InputRequired => {
                    let gate =
                        gate_from_task(&task, attempt_id, None).map_err(InvocationError::Failed)?;
                    self.execution_store
                        .park(attempt_id, driver, gate)
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    return Err(InvocationError::Parked);
                }
                TaskState::Failed | TaskState::Canceled | TaskState::Rejected => {
                    self.execution_store
                        .close_open_gates(attempt_id, driver)
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    let state = format!("{:?}", task.status.state);
                    self.execution_store
                        .record_attempt_terminal(attempt_id, driver, &state, Some(&state))
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    return Err(InvocationError::Retryable(format!(
                        "remote task ended in {state}"
                    )));
                }
                TaskState::AuthRequired => {
                    let message = "authentication required by remote agent; check the configured credential reference";
                    self.execution_store
                        .record_attempt_terminal(attempt_id, driver, message, Some("auth_required"))
                        .await
                        .map_err(|e| InvocationError::Failed(e.to_string()))?;
                    return Err(InvocationError::Failed(message.into()));
                }
                _ => {}
            }
            tokio::time::sleep(POLL_INTERVAL).await;
            task = match client.get_task(&target.interface, &task.id, None).await {
                Ok(task) => task,
                Err(error) => {
                    let _ = self
                        .registry
                        .record_transport_failure(&target.registration_id, &error.to_string())
                        .await;
                    return Err(InvocationError::Unknown(error.to_string()));
                }
            };
            self.execution_store
                .update_remote_state(attempt_id, driver, &format!("{:?}", task.status.state))
                .await
                .map_err(|e| InvocationError::Failed(e.to_string()))?;
        }
    }

    fn client(&self, target: &ResolvedInterface) -> Result<A2aClient, String> {
        let client = A2aClient::new();
        if let Some(reference) = &target.credential_ref {
            let token = self
                .credentials
                .get(reference)
                .ok_or_else(|| format!("credential reference '{reference}' is not configured"))?;
            client
                .with_bearer_for_origin(&target.interface.url, token.clone())
                .map_err(|e| e.to_string())
        } else {
            Ok(client)
        }
    }

    async fn validate_data_modes(
        &self,
        target: &ResolvedInterface,
        selected_skill_id: Option<&str>,
        require_input: bool,
        require_output: bool,
    ) -> Result<(), String> {
        let client = self.client(target)?;
        let card = client
            .fetch_card(&target.card_url)
            .await
            .map_err(|e| e.to_string())?
            .card;
        card.validate_bearer_credential(target.credential_ref.is_some())?;
        let skill = match selected_skill_id {
            Some(selected) => Some(
                card.skills
                    .iter()
                    .find(|skill| skill.id == selected)
                    .ok_or_else(|| {
                        format!("selected skill '{selected}' is absent from the current agent card")
                    })?,
            ),
            None => card
                .skills
                .iter()
                .find(|skill| target.skill_ids.iter().any(|id| id == &skill.id)),
        };
        let inputs = skill
            .map(|s| &s.input_modes)
            .filter(|m| !m.is_empty())
            .unwrap_or(&card.default_input_modes);
        let outputs = skill
            .map(|s| &s.output_modes)
            .filter(|m| !m.is_empty())
            .unwrap_or(&card.default_output_modes);
        if require_input && !inputs.iter().any(|mode| mode == "application/json") {
            return Err("agent card does not advertise application/json input".into());
        }
        if require_output && !outputs.iter().any(|mode| mode == "application/json") {
            return Err("agent card does not advertise application/json output".into());
        }
        Ok(())
    }

    async fn claim(&self, wid: &str, driver: &str) -> Result<(), AetherError> {
        let now = chrono::Utc::now();
        let ok = self
            .execution_store
            .claim_execution(
                wid,
                driver,
                &now.to_rfc3339(),
                &(now + chrono::Duration::seconds(LEASE_SECS)).to_rfc3339(),
            )
            .await?;
        if ok {
            let store = self.execution_store.clone();
            let workflow_id = wid.to_owned();
            let driver_id = driver.to_owned();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs((LEASE_SECS / 3) as u64)).await;
                    let expiry =
                        (chrono::Utc::now() + chrono::Duration::seconds(LEASE_SECS)).to_rfc3339();
                    match store.renew_lease(&workflow_id, &driver_id, &expiry).await {
                        Ok(true) => {}
                        Ok(false) | Err(_) => break,
                    }
                }
            });
            Ok(())
        } else {
            Err(AetherError::WorkflowError {
                message: "workflow is held by another live driver".into(),
            })
        }
    }

    pub async fn recoverable(&self) -> Result<Vec<ExecutionRecord>, AetherError> {
        self.execution_store.list_active().await
    }

    pub async fn recover(&self, workflow_id: Uuid) -> Outcome {
        self.drive_accepted(workflow_id).await
    }

    async fn recover_claimed(
        &self,
        workflow_id: Uuid,
        driver: &str,
        record: ExecutionRecord,
    ) -> Outcome {
        let dag = match serde_json::from_str::<DagSpec>(&record.workflow_spec) {
            Ok(dag) => dag,
            Err(_) => match serde_json::from_str::<ProgrammaticWorkflowRecord>(&record.workflow_spec) {
                Ok(saved) if saved.kind == "programmatic" => return failed("", "programmatic workflow recovery requires its in-process policy; call recover_programmatic"),
                Ok(_) => return failed("", "unknown persisted workflow kind"),
                Err(error) => return failed("", error),
            },
        };
        let initial = match serde_json::from_str(&record.initial_payload) {
            Ok(value) => value,
            Err(e) => return failed("", e),
        };
        self.reconcile_and_run(workflow_id, driver, &dag, initial, None)
            .await
    }

    pub async fn recover_programmatic(
        &self,
        workflow_id: Uuid,
        workflow: &ProgrammaticWorkflow,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let Some((record, _)) = (match self.execution_store.load_execution(&wid).await {
            Ok(value) => value,
            Err(error) => return failed("", error),
        }) else {
            return failed("", "workflow not found");
        };
        let saved = match serde_json::from_str::<ProgrammaticWorkflowRecord>(&record.workflow_spec)
        {
            Ok(saved) if saved.kind == "programmatic" => saved,
            Ok(_) => return failed("", "workflow was not submitted programmatically"),
            Err(error) => return failed("", error),
        };
        if serde_json::to_value(&saved.dag).ok() != serde_json::to_value(&workflow.dag).ok() {
            return failed(
                "",
                "supplied programmatic DAG does not match the persisted workflow",
            );
        }
        let initial = match serde_json::from_str(&record.initial_payload) {
            Ok(value) => value,
            Err(error) => return failed("", error),
        };
        let driver = Uuid::new_v4().to_string();
        if let Err(error) = self.claim(&wid, &driver).await {
            return failed("", error);
        }
        let result = self
            .reconcile_and_run(workflow_id, &driver, &workflow.dag, initial, Some(workflow))
            .await;
        let _ = self.execution_store.release_execution(&wid, &driver).await;
        result
    }

    async fn reconcile_and_run(
        &self,
        workflow_id: Uuid,
        driver: &str,
        dag: &DagSpec,
        initial: Value,
        programmatic: Option<&ProgrammaticWorkflow>,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let outbox = match self.execution_store.list_pending_outbox(&wid).await {
            Ok(entries) => entries,
            Err(error) => return failed("", error),
        };
        for gate in outbox {
            let key = gate.request.key;
            let attempt = match self.execution_store.load_attempt(&key.attempt_id).await {
                Ok(Some(attempt)) => attempt,
                Ok(None) => return failed("", "saved decision attempt is missing"),
                Err(error) => return failed("", error),
            };
            match self.deliver_decision(&key, driver, &attempt).await {
                Ok(InvocationResult::Direct(value) | InvocationResult::Completed(value)) => {
                    if let Err(error) = self
                        .execution_store
                        .commit_output(&attempt.attempt_id, driver, value)
                        .await
                    {
                        return failed("", error);
                    }
                }
                Err(InvocationError::Parked) => {}
                Err(
                    InvocationError::Unknown(error)
                    | InvocationError::Failed(error)
                    | InvocationError::Retryable(error),
                ) => return failed("", error),
            }
        }
        let attempts = match self.execution_store.list_attempts(&wid).await {
            Ok(v) => v,
            Err(e) => return failed("", e),
        };
        for (index, attempt) in attempts.iter().enumerate() {
            if attempt.delivery_state == DeliveryState::Terminal {
                if attempt.output.is_some() {
                    continue;
                }
                let superseded_by_success = attempts[index + 1..].iter().any(|later| {
                    later.owner.scope == attempt.owner.scope && later.output.is_some()
                });
                if superseded_by_success {
                    continue;
                }
                return failed(
                    attempt.owner.scope.node_id().unwrap_or("planner"),
                    attempt
                        .diagnostic
                        .clone()
                        .unwrap_or_else(|| "saved remote attempt is terminal".into()),
                );
            }
            if attempt.task_id.is_none() {
                let retry_same_message = match attempt.delivery_state {
                    DeliveryState::Prepared => true,
                    DeliveryState::PossiblySent | DeliveryState::DeliveryUnknown
                        if attempt.target.replay_same_message_id =>
                    {
                        if attempt.delivery_state == DeliveryState::PossiblySent {
                            if let Err(error) = self
                                .execution_store
                                .mark_delivery_unknown(
                                    &attempt.attempt_id,
                                    driver,
                                    "recovered possibly-sent attempt without remote task ID",
                                )
                                .await
                            {
                                return failed("", error);
                            }
                        }
                        if let Err(error) = self
                            .execution_store
                            .rearm_attempt_replay(&attempt.attempt_id, driver)
                            .await
                        {
                            return failed("", error);
                        }
                        true
                    }
                    DeliveryState::PossiblySent | DeliveryState::DeliveryUnknown => {
                        return failed(
                            attempt.owner.scope.node_id().unwrap_or("planner"),
                            format!("attempt {} has unknown delivery without a task ID; same-message-ID replay is disabled", attempt.attempt_id),
                        );
                    }
                    DeliveryState::Accepted => {
                        return failed(
                            attempt.owner.scope.node_id().unwrap_or("planner"),
                            format!(
                                "accepted attempt {} has no remote task ID or committed output",
                                attempt.attempt_id
                            ),
                        );
                    }
                    _ => false,
                };
                if retry_same_message {
                    match self
                        .invoke(
                            &attempt.target,
                            &attempt.outbound,
                            &attempt.attempt_id,
                            driver,
                        )
                        .await
                    {
                        Ok(
                            InvocationResult::Direct(value) | InvocationResult::Completed(value),
                        ) => {
                            if let Err(error) = self
                                .execution_store
                                .commit_output(&attempt.attempt_id, driver, value)
                                .await
                            {
                                return failed("", error);
                            }
                        }
                        Err(InvocationError::Parked) => {}
                        Err(
                            InvocationError::Unknown(error)
                            | InvocationError::Failed(error)
                            | InvocationError::Retryable(error),
                        ) => return failed("", error),
                    }
                    continue;
                }
            }
            if let Some(task_id) = attempt.task_id.as_deref() {
                let client = match self.client(&attempt.target) {
                    Ok(c) => c,
                    Err(e) => return failed("", e),
                };
                let remote = match client
                    .get_task(&attempt.target.interface, task_id, None)
                    .await
                {
                    Ok(t) => t,
                    Err(e) => return failed("", e),
                };
                match self
                    .poll_task(client, &attempt.target, remote, &attempt.attempt_id, driver)
                    .await
                {
                    Ok(InvocationResult::Direct(value) | InvocationResult::Completed(value))
                        if attempt.output.is_none() =>
                    {
                        if let Err(error) = self
                            .execution_store
                            .commit_output(&attempt.attempt_id, driver, value)
                            .await
                        {
                            return failed("", error);
                        }
                    }
                    Ok(_) | Err(InvocationError::Parked) => {}
                    Err(
                        InvocationError::Unknown(error)
                        | InvocationError::Failed(error)
                        | InvocationError::Retryable(error),
                    ) => return failed("", error),
                }
            }
        }
        self.run_dag(workflow_id, driver, dag, initial, programmatic)
            .await
    }

    pub async fn pending_requests(
        &self,
        workflow_id: Uuid,
    ) -> Result<Vec<GateRecord>, AetherError> {
        self.execution_store
            .list_pending_gates(&workflow_id.to_string())
            .await
    }

    pub async fn suspended_node(&self, workflow_id: Uuid) -> Result<Option<String>, AetherError> {
        let Some((_, nodes)) = self
            .execution_store
            .load_execution(&workflow_id.to_string())
            .await?
        else {
            return Ok(None);
        };
        Ok(nodes
            .into_iter()
            .find(|node| matches!(node.status, crate::NodeStatus::Suspended))
            .map(|node| node.node_id))
    }

    pub async fn resume_execution(
        &self,
        workflow_id: Uuid,
        node_id: &str,
        gate_key: GateKey,
        input: GateDecisionInput,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let driver = Uuid::new_v4().to_string();
        if let Err(e) = self.claim(&wid, &driver).await {
            return failed(node_id, e);
        }
        let result = self
            .resume_inner(workflow_id, node_id, gate_key, input, &driver, None)
            .await;
        let _ = self.execution_store.release_execution(&wid, &driver).await;
        result
    }

    pub async fn resume_programmatic(
        &self,
        workflow_id: Uuid,
        workflow: &ProgrammaticWorkflow,
        node_id: &str,
        gate_key: GateKey,
        input: GateDecisionInput,
    ) -> Outcome {
        let wid = workflow_id.to_string();
        let driver = Uuid::new_v4().to_string();
        if let Err(error) = self.claim(&wid, &driver).await {
            return failed(node_id, error);
        }
        let result = self
            .resume_inner(
                workflow_id,
                node_id,
                gate_key,
                input,
                &driver,
                Some(workflow),
            )
            .await;
        let _ = self.execution_store.release_execution(&wid, &driver).await;
        result
    }

    async fn resume_inner(
        &self,
        workflow_id: Uuid,
        node_id: &str,
        key: GateKey,
        input: GateDecisionInput,
        driver: &str,
        programmatic: Option<&ProgrammaticWorkflow>,
    ) -> Outcome {
        let gate = match self.execution_store.load_gate(&key).await {
            Ok(Some(gate)) => gate,
            Ok(None) => return failed(node_id, "gate not found"),
            Err(e) => return failed(node_id, e),
        };
        if gate.request.key != key || gate.state != crate::GateState::Open {
            return failed(node_id, "gate is stale, expired, or already decided");
        }
        let workflow_record = match self
            .execution_store
            .load_execution(&workflow_id.to_string())
            .await
        {
            Ok(Some((record, _))) => record,
            Ok(None) => return failed(node_id, "workflow not found"),
            Err(error) => return failed(node_id, error),
        };
        if let Ok(saved) =
            serde_json::from_str::<ProgrammaticWorkflowRecord>(&workflow_record.workflow_spec)
        {
            if programmatic.is_none() {
                return failed(
                    node_id,
                    "programmatic workflow resume requires its in-process policy",
                );
            }
            if programmatic.and_then(|value| serde_json::to_value(&value.dag).ok())
                != serde_json::to_value(saved.dag).ok()
            {
                return failed(
                    node_id,
                    "supplied programmatic DAG does not match the persisted workflow",
                );
            }
        }
        if let Some(deadline) = &gate.request.deadline {
            if chrono::DateTime::parse_from_rfc3339(deadline)
                .ok()
                .is_some_and(|dt| dt <= chrono::Utc::now())
            {
                let _ = self
                    .execution_store
                    .expire_gate(&key, &chrono::Utc::now().to_rfc3339())
                    .await;
                return failed(node_id, "gate has expired");
            }
        }
        let attempt = match self.execution_store.load_attempt(&key.attempt_id).await {
            Ok(Some(a)) => a,
            Ok(None) => return failed(node_id, "attempt not found"),
            Err(e) => return failed(node_id, e),
        };
        if attempt.owner.workflow_id != workflow_id.to_string()
            || attempt
                .owner
                .scope
                .node_id()
                .is_some_and(|owner_node| owner_node != node_id)
            || (attempt.owner.scope == AttemptScope::Planning && node_id != "planner")
        {
            return failed(
                node_id,
                "gate does not belong to the requested workflow node",
            );
        }
        let (Some(task_id), Some(context_id)) =
            (attempt.task_id.as_deref(), attempt.context_id.as_deref())
        else {
            return failed(node_id, "gate has no remote task reference");
        };
        let decision = match gate.request.build_decision(&input, task_id, context_id) {
            Ok(d) => d,
            Err(e) => return failed(node_id, e),
        };
        if let Err(e) = self
            .execution_store
            .record_decision(key.clone(), decision.clone())
            .await
        {
            return failed(node_id, e);
        }
        let delivered = match self.deliver_decision(&key, driver, &attempt).await {
            Ok(result) => result,
            Err(InvocationError::Parked) => return Outcome::Suspended { workflow_id },
            Err(
                InvocationError::Unknown(error)
                | InvocationError::Failed(error)
                | InvocationError::Retryable(error),
            ) => return failed(node_id, error),
        };
        let output = match delivered {
            InvocationResult::Direct(value) | InvocationResult::Completed(value) => value,
        };
        if let Err(error) = self
            .execution_store
            .commit_output(&attempt.attempt_id, driver, output.clone())
            .await
        {
            return failed(node_id, error);
        }
        let Some((record, _)) = (match self
            .execution_store
            .load_execution(&workflow_id.to_string())
            .await
        {
            Ok(v) => v,
            Err(e) => return failed(node_id, e),
        }) else {
            return failed(node_id, "workflow not found");
        };
        if record.workflow_spec.is_empty() {
            let dag = match DagSpec::parse(&output).and_then(|d| {
                d.validate()?;
                validate_cycles(&d)?;
                Ok(d)
            }) {
                Ok(dag) => dag,
                Err(error) => return failed("planner", error),
            };
            for node in &dag.nodes {
                let target = match self
                    .registry
                    .resolve(node.agent.as_deref(), node.capability.as_deref())
                    .await
                {
                    Ok(t) => t,
                    Err(e) => return failed(&node.id, e),
                };
                if let Err(error) = self
                    .validate_data_modes(&target, node.capability.as_deref(), true, false)
                    .await
                {
                    return failed(&node.id, error);
                }
            }
            let ids: Vec<String> = dag.nodes.iter().map(|node| node.id.clone()).collect();
            if let Err(error) = self
                .execution_store
                .activate_workflow(
                    &workflow_id.to_string(),
                    &serde_json::to_string(&dag).unwrap_or_default(),
                    &ids,
                    driver,
                )
                .await
            {
                return failed("planner", error);
            }
            return self
                .run_dag(
                    workflow_id,
                    driver,
                    &dag,
                    match serde_json::from_str(&record.initial_payload) {
                        Ok(v) => v,
                        Err(e) => return failed("planner", e),
                    },
                    None,
                )
                .await;
        }
        let dag = match serde_json::from_str::<DagSpec>(&record.workflow_spec) {
            Ok(dag) => dag,
            Err(_) => {
                match serde_json::from_str::<ProgrammaticWorkflowRecord>(&record.workflow_spec) {
                    Ok(saved) if saved.kind == "programmatic" => saved.dag,
                    Ok(_) => return failed(node_id, "unknown persisted workflow kind"),
                    Err(error) => return failed(node_id, error),
                }
            }
        };
        let initial = match serde_json::from_str(&record.initial_payload) {
            Ok(v) => v,
            Err(e) => return failed(node_id, e),
        };
        self.run_dag(workflow_id, driver, &dag, initial, programmatic)
            .await
    }

    async fn deliver_decision(
        &self,
        key: &GateKey,
        driver: &str,
        attempt: &crate::ExecutionAttempt,
    ) -> Result<InvocationResult, InvocationError> {
        let Some(gate) = self.execution_store.load_gate(key).await.ok().flatten() else {
            return Err(InvocationError::Failed("gate disappeared".into()));
        };
        let Some(decision) = gate.decision else {
            return Err(InvocationError::Failed(
                "gate has no recorded decision".into(),
            ));
        };
        let Some(task_id) = decision.outbound.message.task_id.as_deref() else {
            return Err(InvocationError::Failed(
                "saved decision has no remote task ID".into(),
            ));
        };
        let client = match self.client(&attempt.target) {
            Ok(c) => c,
            Err(e) => return Err(InvocationError::Failed(e)),
        };
        let remote = client
            .get_task(&attempt.target.interface, task_id, None)
            .await
            .map_err(|e| InvocationError::Unknown(e.to_string()))?;
        if gate.outbox_state == Some(crate::OutboxState::Pending) {
            let terminal = match remote.status.state {
                TaskState::Completed => Some(task_output(&remote)),
                TaskState::Failed | TaskState::Canceled | TaskState::Rejected => Some(Err(
                    format!("remote task ended in {:?}", remote.status.state),
                )),
                _ => None,
            };
            if let Some(terminal) = terminal {
                return self
                    .execution_store
                    .obsolete_unsent_decision(key, driver, &remote, terminal)
                    .await
                    .map_err(|error| InvocationError::Failed(error.to_string()))?
                    .map(InvocationResult::Completed)
                    .map_err(InvocationError::Failed);
            }
        }
        if remote.status.state == TaskState::InputRequired {
            let current_request = gate_from_task(&remote, &attempt.attempt_id, None)
                .map_err(InvocationError::Failed)?;
            if current_request.key.identity != gate.request.key.identity
                || current_request.kind != gate.request.kind
                || current_request.prompt != gate.request.prompt
                || current_request.details != gate.request.details
                || current_request.options != gate.request.options
            {
                return Err(InvocationError::Failed(
                    "remote input request changed since the saved decision".into(),
                ));
            }
        }
        if remote.status.state != TaskState::InputRequired {
            if matches!(
                gate.outbox_state,
                Some(crate::OutboxState::PossiblySent | crate::OutboxState::DeliveryUnknown)
            ) {
                self.execution_store
                    .mark_decision_accepted(key, driver)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                return self
                    .poll_task(client, &attempt.target, remote, &attempt.attempt_id, driver)
                    .await;
            }
            return Err(InvocationError::Failed("remote task no longer has this input request, but the decision was not sent by Aether".into()));
        }
        if gate.outbox_state == Some(crate::OutboxState::DeliveryUnknown)
            || gate.outbox_state == Some(crate::OutboxState::PossiblySent)
        {
            if !attempt.target.replay_same_message_id {
                return Err(InvocationError::Unknown(
                    "decision delivery is uncertain; replay is disabled".into(),
                ));
            }
            if gate.outbox_state == Some(crate::OutboxState::DeliveryUnknown) {
                self.execution_store
                    .rearm_decision_replay(key, driver)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
            }
        }
        if gate.outbox_state == Some(crate::OutboxState::Pending) {
            self.execution_store
                .mark_decision_potentially_sent(key, driver)
                .await
                .map_err(|e| InvocationError::Failed(e.to_string()))?;
        }
        match client
            .send_message(&attempt.target.interface, decision.outbound)
            .await
        {
            Ok(SendOutcome::Message(message)) => {
                self.execution_store
                    .mark_decision_accepted(key, driver)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                message_output(&message)
                    .map(InvocationResult::Direct)
                    .map_err(InvocationError::Failed)
            }
            Ok(SendOutcome::Task(task)) => {
                self.execution_store
                    .mark_decision_accepted(key, driver)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                self.execution_store
                    .bind_remote(&attempt.attempt_id, driver, &task.id, &task.context_id)
                    .await
                    .map_err(|e| InvocationError::Failed(e.to_string()))?;
                self.poll_task(client, &attempt.target, task, &attempt.attempt_id, driver)
                    .await
            }
            Err(A2aError::DeliveryUnknown(error)) => {
                let _ = self
                    .execution_store
                    .mark_decision_delivery_unknown(key, driver)
                    .await;
                Err(InvocationError::Unknown(error.to_string()))
            }
            Err(error) => Err(InvocationError::Failed(error.to_string())),
        }
    }

    pub async fn expire_gates(&self) -> Result<Vec<(String, String)>, AetherError> {
        let expired = self
            .execution_store
            .expire_gates(&chrono::Utc::now().to_rfc3339())
            .await?;
        for (workflow_id, node_id) in &expired {
            if let Ok(Some((_, _))) = self.execution_store.load_execution(workflow_id).await {
                if let Ok(attempts) = self.execution_store.list_attempts(workflow_id).await {
                    if let Some(attempt) = attempts.into_iter().rev().find(|attempt| match &attempt
                        .owner
                        .scope
                    {
                        AttemptScope::Planning => node_id == "planner",
                        AttemptScope::Node {
                            node_id: owner_node,
                        } => owner_node == node_id,
                    }) {
                        if let Some(task_id) = attempt.task_id.as_deref() {
                            let outcome = match self.client(&attempt.target) {
                                Ok(client) => match client
                                    .cancel_task(&attempt.target.interface, task_id)
                                    .await
                                {
                                    Ok(task) => format!(
                                        "accepted with remote state {:?}",
                                        task.status.state
                                    ),
                                    Err(error) => format!("failed: {error}"),
                                },
                                Err(error) => format!("not attempted: {error}"),
                            };
                            let _ = self
                                .execution_store
                                .record_cancel_outcome(&attempt.attempt_id, &outcome)
                                .await;
                        }
                    }
                }
            }
        }
        Ok(expired)
    }

    pub async fn list_capabilities(&self) -> Result<Vec<String>, AetherError> {
        let mut caps: Vec<String> = self
            .registry
            .list()
            .await?
            .into_iter()
            .filter(|r| r.eligible)
            .flat_map(|r| r.skill_ids)
            .collect();
        caps.sort();
        caps.dedup();
        Ok(caps)
    }
}

impl AttemptScope {
    fn node_id(&self) -> Option<&str> {
        if let Self::Node { node_id } = self {
            Some(node_id)
        } else {
            None
        }
    }
}

enum InvocationResult {
    Direct(Value),
    Completed(Value),
}
enum InvocationError {
    Parked,
    Unknown(String),
    Retryable(String),
    Failed(String),
}

fn failed(node: &str, error: impl std::fmt::Display) -> Outcome {
    Outcome::Failed {
        node: node.into(),
        error: error.to_string(),
    }
}

fn request(parts: Vec<Part>) -> SendMessageRequest {
    let mut message = Message::user(parts);
    message.message_id = Uuid::new_v4().to_string();
    SendMessageRequest::new(message)
}

fn message_output(message: &Message) -> Result<Value, String> {
    if message.parts.len() != 1 {
        return Err("direct A2A result must contain exactly one data or text part".into());
    }
    let part = &message.parts[0];
    if let Some(data) = &part.data {
        Ok(data.clone())
    } else if let Some(text) = &part.text {
        Ok(Value::String(text.clone()))
    } else {
        Err("direct A2A result has no supported text/data part".into())
    }
}

fn task_output(task: &Task) -> Result<Value, String> {
    match task
        .node_output()
        .ok_or_else(|| "completed A2A task contains no output artifact".to_string())?
    {
        NodeOutput::Single(NodeValue::Text(text)) => Ok(Value::String(text)),
        NodeOutput::Single(NodeValue::Data(value)) => Ok(value),
        NodeOutput::Single(NodeValue::File {
            raw,
            url,
            filename,
            media_type,
        }) => Ok(json!({"raw":raw,"url":url,"filename":filename,"mediaType":media_type})),
        NodeOutput::Artifacts(artifacts) => {
            serde_json::to_value(artifacts).map_err(|e| e.to_string())
        }
    }
}

fn gate_from_task(
    task: &Task,
    attempt_id: &str,
    default_deadline: Option<String>,
) -> Result<GateRequest, String> {
    let status_message = task.status.message.as_ref();
    let mut kind = "clarification".to_string();
    let mut prompt = String::new();
    let mut identity = None;
    let mut details = None;
    let mut options = Vec::new();
    if let Some(message) = status_message {
        identity = Some(GateIdentity::StatusMessageId(message.message_id.clone()));
        for part in &message.parts {
            if let Some(text) = &part.text {
                prompt.push_str(text);
            }
            if let Some(data) = &part.data {
                if data.get("type").and_then(Value::as_str) == Some("approval.request") {
                    kind = data
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("approval")
                        .to_owned();
                    let req = data
                        .get("requestId")
                        .and_then(Value::as_str)
                        .ok_or("approval request is missing requestId")?;
                    identity = Some(GateIdentity::RequestId(req.to_owned()));
                    if let Some(p) = data.get("prompt").and_then(Value::as_str) {
                        prompt = p.to_owned();
                    }
                    details = data.get("details").cloned();
                    options = data
                        .get("options")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(|o| {
                            Some(crate::GateOption {
                                id: o.get("id")?.as_str()?.to_owned(),
                                label: o.get("label")?.as_str()?.to_owned(),
                            })
                        })
                        .collect();
                }
            }
        }
    }
    let identity = identity.unwrap_or(GateIdentity::Generation(1));
    let deadline = status_message
        .and_then(|m| {
            m.parts
                .iter()
                .filter_map(|p| p.data.as_ref())
                .find_map(|d| d.get("deadline").and_then(Value::as_str).map(str::to_owned))
        })
        .or(default_deadline);
    Ok(GateRequest {
        key: GateKey {
            attempt_id: attempt_id.into(),
            identity,
        },
        kind,
        prompt,
        details,
        options,
        deadline,
    })
}

fn validate_cycles(dag: &DagSpec) -> Result<(), AetherError> {
    fn visit<'a>(
        id: &'a str,
        nodes: &'a HashMap<&'a str, &'a DagNode>,
        temporary: &mut HashSet<&'a str>,
        permanent: &mut HashSet<&'a str>,
    ) -> bool {
        if permanent.contains(id) {
            return true;
        }
        if !temporary.insert(id) {
            return false;
        }
        if nodes[id]
            .depends_on
            .iter()
            .any(|dep| !visit(dep, nodes, temporary, permanent))
        {
            return false;
        }
        temporary.remove(id);
        permanent.insert(id);
        true
    }
    let nodes: HashMap<_, _> = dag.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
    let (mut temporary, mut permanent) = (HashSet::new(), HashSet::new());
    for id in nodes.keys() {
        if !visit(id, &nodes, &mut temporary, &mut permanent) {
            return Err(AetherError::WorkflowError {
                message: "DAG contains a dependency cycle".into(),
            });
        }
    }
    Ok(())
}
