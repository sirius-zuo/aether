//! Cross-repo restart proof against AgentVerse's production A2A HTTP routes.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};

use aether_core::{
    card_registry::{CardRegistry, DestinationConfig, RegistryPolicy, RegistryStore},
    execution_store::AttemptScope,
    orchestrator::Orchestrator,
    registry_server::make_registry_router,
    ExecutionStatus, ExecutionStore, Outcome,
};
use aether_dashboard::{AppState, DashboardConfig};
use agentverse::{
    memory::Message, AgentError, Config, HitlInterrupt, LlmRunner, PromptRegistry, ProviderConfig,
    RunStrategy, StrategyOutcome,
};
use agentverse_agent::{agent::HitlConfig, http::build_router, A2aConfig, A2aSkill, Agent};
use agentverse_hitl::{HitlPolicy, InMemoryQueue};
use agentverse_memory::a2a_task::SqliteA2aTaskStore;
use agentverse_session::SqliteSessionMemory;
use agentverse_tools::ToolRegistry;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

const E2E_BEARER_TOKEN: &str = "aether-suspend-resume-e2e-token";

struct DeterministicStrategy {
    role: &'static str,
    calls: Arc<AtomicUsize>,
    merge_input: Option<Arc<Mutex<String>>>,
}

#[async_trait::async_trait]
impl RunStrategy for DeterministicStrategy {
    async fn run(&self, messages: Vec<Message>) -> Result<StrategyOutcome, AgentError> {
        match self.role {
            "planner" => {
                let dag = json!({"nodes":[
                    {"id":"left","capability":"left","depends_on":[]},
                    {"id":"right","capability":"right","depends_on":[]},
                    {"id":"merge","capability":"merge","depends_on":["left","right"]}
                ]});
                Ok(StrategyOutcome::Done(dag.to_string()))
            }
            "left" if self.calls.fetch_add(1, Ordering::SeqCst) == 0 => {
                Ok(StrategyOutcome::Interrupted(HitlInterrupt {
                    approval_id: Uuid::new_v4(),
                    kind_json: json!({"ToolApproval":{"tool_name":"example_gate","args":{"action":"continue"}}}).to_string(),
                    history: vec![],
                    pending_calls: vec![],
                    active_tool_names: vec!["example_gate".into()],
                }))
            }
            "left" => Ok(StrategyOutcome::Done("left-finished".into())),
            "right" => {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(StrategyOutcome::Done("right-finished".into()))
            }
            "merge" => {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let input = messages.last().map(Message::as_text).unwrap_or_default();
                *self.merge_input.as_ref().unwrap().lock().unwrap() = input.clone();
                Ok(StrategyOutcome::Done(format!("merged: {input}")))
            }
            _ => unreachable!(),
        }
    }
}

struct RunningAgent {
    card_url: String,
    endpoint: String,
    _task_store: Arc<SqliteA2aTaskStore>,
}

fn attempt_node_id(scope: &AttemptScope) -> &str {
    match scope {
        AttemptScope::Planning => "planner",
        AttemptScope::Node { node_id } => node_id,
    }
}

async fn start_agent(
    temp: &TempDir,
    role: &'static str,
    calls: Arc<AtomicUsize>,
    merge_input: Option<Arc<Mutex<String>>>,
) -> RunningAgent {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = format!("http://{address}/a2a");
    let stem = temp.path().join(role);
    let sessions_url = format!("sqlite://{}", stem.with_extension("sessions.db").display());
    let tasks_url = format!("sqlite://{}", stem.with_extension("tasks.db").display());
    let sessions = Arc::new(SqliteSessionMemory::new(&sessions_url).await.unwrap());
    let task_store = Arc::new(SqliteA2aTaskStore::new(&tasks_url).await.unwrap());
    let runner = Arc::new(
        LlmRunner::from_config(Config {
            provider: ProviderConfig::openai(
                "stub",
                "unused",
                Some("http://127.0.0.1:1/v1".into()),
            ),
            max_messages: 10,
            tools: vec![],
            prompts_dir: None,
            system_prompt: None,
        })
        .unwrap(),
    );
    let prompts = Arc::new(PromptRegistry::new());
    let strategy = Arc::new(DeterministicStrategy {
        role,
        calls,
        merge_input,
    });
    let config = A2aConfig {
        name: format!("{role} example agent"),
        description: "Deterministic A2A integration fixture".into(),
        version: "1.0.0".into(),
        endpoint: endpoint.clone(),
        public_skills: vec![A2aSkill {
            id: if role == "planner" {
                "plan".into()
            } else {
                role.into()
            },
            name: role.into(),
            description: format!("{role} skill"),
            tags: vec![],
            input_modes: vec!["application/json".into(), "text/plain".into()],
            output_modes: vec!["application/json".into(), "text/plain".into()],
        }],
        default_input_modes: vec!["application/json".into(), "text/plain".into()],
        default_output_modes: vec!["application/json".into(), "text/plain".into()],
        principal: "aether-e2e".into(),
        output_validator: (role == "planner").then(|| agentverse_agent::A2aOutputValidator {
            media_type: "application/json".into(),
            validate: Arc::new(|value| {
                aether_core::DagSpec::parse(value)
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            }),
        }),
        decision_ttl_seconds: Some(300),
    };
    let agent = Agent::builder(runner, ToolRegistry::new(), prompts, sessions, strategy)
        .with_hitl(HitlConfig {
            policy: HitlPolicy::new(),
            queue: Arc::new(InMemoryQueue::new()),
        })
        .with_a2a(config, task_store.clone())
        .build();
    let router = build_router(agent);
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let card_url = format!("http://{address}/.well-known/agent-card.json");
    let client = reqwest::Client::new();
    for _ in 0..100 {
        if client.get(&card_url).send().await.is_ok() {
            return RunningAgent {
                card_url,
                endpoint,
                _task_store: task_store,
            };
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("AgentVerse A2A service did not start at {endpoint}");
}

#[tokio::test]
async fn restart_recovers_original_gate_and_keyed_fan_in_once() {
    // This integration test is run as an isolated one-test process. AgentVerse
    // snapshots API_KEY when its HTTP auth middleware first handles a request.
    std::env::set_var("API_KEY", E2E_BEARER_TOKEN);

    let temp = TempDir::new().unwrap();
    let left_calls = Arc::new(AtomicUsize::new(0));
    let right_calls = Arc::new(AtomicUsize::new(0));
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let merge_input = Arc::new(Mutex::new(String::new()));
    let planner = start_agent(&temp, "planner", Arc::new(AtomicUsize::new(0)), None).await;
    let left = start_agent(&temp, "left", left_calls.clone(), None).await;
    let right = start_agent(&temp, "right", right_calls.clone(), None).await;
    let merge = start_agent(
        &temp,
        "merge",
        merge_calls.clone(),
        Some(merge_input.clone()),
    )
    .await;

    let registry_path = temp.path().join("registry.db");
    let execution_path = temp.path().join("execution.db");
    let destination = |agent: &RunningAgent, replay: bool| DestinationConfig {
        interface_url: agent.endpoint.clone(),
        credential_ref: Some("local-e2e".into()),
        replay_same_message_id: replay,
    };
    let registry = CardRegistry::new(
        RegistryStore::open(registry_path.to_str().unwrap()).unwrap(),
        RegistryPolicy {
            allow_loopback_http: true,
            destinations: vec![
                destination(&planner, false),
                destination(&left, true),
                destination(&right, false),
                destination(&merge, false),
            ],
            ..RegistryPolicy::default()
        },
    );
    let registry_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let registry_addr = registry_listener.local_addr().unwrap();
    let registry_router = make_registry_router(registry.clone(), 30);
    tokio::spawn(async move {
        axum::serve(registry_listener, registry_router)
            .await
            .unwrap()
    });
    let management = format!("http://{registry_addr}/registry/agents");
    let http = reqwest::Client::new();
    for agent in [&planner, &left, &right, &merge] {
        let response = http
            .post(&management)
            .json(&json!({"card_url":agent.card_url}))
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "registry returned {}",
            response.status()
        );
    }

    let execution = ExecutionStore::open(execution_path.to_str().unwrap()).unwrap();
    let credentials: std::collections::HashMap<String, String> =
        [("local-e2e".to_string(), E2E_BEARER_TOKEN.to_string())].into();
    let orchestrator =
        Orchestrator::new(registry, execution.clone()).with_credentials(credentials.clone());
    let workflow_id = Uuid::new_v4();
    let initial = orchestrator
        .submit_with_id(workflow_id, json!({"question":"Should we proceed?"}))
        .await;
    assert!(
        matches!(initial, Outcome::Suspended { workflow_id: id } if id == workflow_id),
        "{initial:?}"
    );
    assert_eq!(
        right_calls.load(Ordering::SeqCst),
        1,
        "independent branch should finish while left is parked"
    );
    assert_eq!(merge_calls.load(Ordering::SeqCst), 0);
    let attempts_before = execution
        .list_attempts(&workflow_id.to_string())
        .await
        .unwrap();
    let original_tasks = attempts_before
        .iter()
        .map(|a| {
            (
                attempt_node_id(&a.owner.scope).to_owned(),
                (a.target.interface.url.clone(), a.task_id.clone()),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert!(
        original_tasks.get("left").unwrap().1.is_some(),
        "left remote task ID must be durable"
    );
    let gate = orchestrator
        .pending_requests(workflow_id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("persisted gate");

    drop(orchestrator);
    drop(execution);
    let reopened_registry = CardRegistry::new(
        RegistryStore::open(registry_path.to_str().unwrap()).unwrap(),
        RegistryPolicy {
            allow_loopback_http: true,
            destinations: vec![
                destination(&planner, false),
                destination(&left, true),
                destination(&right, false),
                destination(&merge, false),
            ],
            ..RegistryPolicy::default()
        },
    );
    let reopened_execution = ExecutionStore::open(execution_path.to_str().unwrap()).unwrap();
    let recovered = Orchestrator::new(reopened_registry, reopened_execution.clone())
        .with_credentials(credentials);
    let recovery_outcome = recovered.recover(workflow_id).await;
    assert!(
        matches!(recovery_outcome, Outcome::Suspended { workflow_id: id } if id == workflow_id),
        "{recovery_outcome:?}"
    );
    let pending = recovered.pending_requests(workflow_id).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].request.key, gate.request.key,
        "restart must preserve the original gate identity"
    );

    let dashboard = aether_dashboard::start(
        AppState::new(recovered.clone()),
        DashboardConfig {
            port: 0,
            auth_token: None,
        },
    )
    .await
    .unwrap();
    let dashboard_base = format!("http://{dashboard}");
    let pending_response = reqwest::get(format!(
        "{dashboard_base}/api/workflows/{workflow_id}/requests"
    ))
    .await
    .unwrap();
    assert!(pending_response.status().is_success());
    let dashboard_gates: Value = pending_response.json().await.unwrap();
    assert_eq!(dashboard_gates.as_array().unwrap().len(), 1);
    assert_eq!(
        dashboard_gates[0]["request"]["key"],
        serde_json::to_value(&gate.request.key).unwrap()
    );
    let response = reqwest::Client::new()
        .post(format!(
            "{dashboard_base}/api/workflows/{workflow_id}/resume"
        ))
        .json(&json!({
            "node_id":"left",
            "gate_key":gate.request.key.clone(),
            "input":{"type":"option","option_id":"allow_once"}
        }))
        .send()
        .await
        .unwrap();
    assert!(
        response.status().is_success(),
        "dashboard resume returned {}",
        response.status()
    );
    let response_value: Value = response.json().await.unwrap();
    let result: Outcome = serde_json::from_value(response_value["outcome"].clone()).unwrap();
    assert!(matches!(result, Outcome::Success(_)), "{result:?}");
    let Outcome::Success(value) = result else {
        unreachable!()
    };
    assert!(value["merge"].as_str().unwrap().contains("merged"));
    assert_eq!(
        left_calls.load(Ordering::SeqCst),
        2,
        "one interrupt and one post-approval completion"
    );
    assert_eq!(
        right_calls.load(Ordering::SeqCst),
        1,
        "right branch must not be replayed"
    );
    assert_eq!(
        merge_calls.load(Ordering::SeqCst),
        1,
        "fan-in downstream invocation exactly once"
    );
    let captured = merge_input.lock().unwrap().clone();
    assert!(
        captured.contains("\"left\"")
            && captured.contains("\"right\"")
            && captured.contains("left-finished")
            && captured.contains("right-finished"),
        "keyed fan-in missing branch outputs: {captured}"
    );

    let attempts_after = reopened_execution
        .list_attempts(&workflow_id.to_string())
        .await
        .unwrap();
    let final_tasks = attempts_after
        .iter()
        .map(|a| {
            (
                attempt_node_id(&a.owner.scope).to_owned(),
                (a.target.interface.url.clone(), a.task_id.clone()),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(attempts_after.len(), attempts_before.len() + 1);
    for (node, saved) in &original_tasks {
        assert_eq!(
            final_tasks.get(node),
            Some(saved),
            "restart/recovery changed the original endpoint or remote task for {node}"
        );
    }
    assert!(
        final_tasks.contains_key("merge"),
        "the dependent fan-in node should be dispatched after resume"
    );
    let (record, _) = reopened_execution
        .load_execution(&workflow_id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        record.status,
        ExecutionStatus::Succeeded,
        "one durable terminal workflow outcome"
    );
    assert_eq!(
        recovered.pending_requests(workflow_id).await.unwrap().len(),
        0
    );
    let applied = reopened_execution
        .load_gate(&gate.request.key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(applied.state, aether_core::resume::GateState::Decided);
    assert_eq!(
        applied.outbox_state,
        Some(aether_core::resume::OutboxState::Accepted)
    );
    assert!(
        applied.decision.is_some(),
        "the original gate has exactly one durable decision record"
    );
    assert_eq!(reopened_execution.list_executions().await.unwrap().len(), 1);
}
