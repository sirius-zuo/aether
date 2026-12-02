use aether_core::a2a_client::{AgentInterface, Message, Part, SendMessageRequest};
use aether_core::card_registry::ResolvedInterface;
use aether_core::execution_store::{
    AttemptOwner, AttemptScope, DeliveryState, ExecutionStatus, ExecutionStore,
};
use aether_core::resume::{GateDecision, GateIdentity, GateKey, GateRequest, LocalDecision};
use serde_json::{json, Value};
use tempfile::NamedTempFile;

fn target() -> ResolvedInterface {
    ResolvedInterface {
        registration_id: "registration-1".into(),
        card_url: "https://agent.example/.well-known/agent-card.json".into(),
        name: "worker".into(),
        skill_ids: vec!["lookup".into()],
        interface: AgentInterface {
            url: "https://agent.example/a2a".into(),
            protocol_binding: "JSONRPC".into(),
            protocol_version: "1.0".into(),
            tenant: None,
        },
        credential_ref: Some("secret-ref:worker".into()),
        replay_same_message_id: true,
    }
}

fn outbound(id: &str, task_id: Option<&str>, context_id: Option<&str>) -> SendMessageRequest {
    SendMessageRequest::new(Message {
        message_id: id.into(),
        role: "ROLE_USER".into(),
        parts: vec![Part::data(json!({"input": "preserve exactly"}))],
        task_id: task_id.map(str::to_owned),
        context_id: context_id.map(str::to_owned),
        metadata: None,
    })
}

fn planning_owner(workflow_id: &str, driver_id: &str) -> AttemptOwner {
    AttemptOwner {
        workflow_id: workflow_id.into(),
        driver_id: driver_id.into(),
        scope: AttemptScope::Planning,
    }
}

fn node_owner(workflow_id: &str, node_id: &str, driver_id: &str) -> AttemptOwner {
    AttemptOwner {
        workflow_id: workflow_id.into(),
        driver_id: driver_id.into(),
        scope: AttemptScope::Node {
            node_id: node_id.into(),
        },
    }
}

async fn create_planning_store(path: &str, workflow_id: &str, driver: &str) -> ExecutionStore {
    let store = ExecutionStore::open(path).unwrap();
    store
        .create_planning_execution(workflow_id, r#"{"goal":"goal"}"#)
        .await
        .unwrap();
    let now = chrono::Utc::now();
    assert!(store
        .claim_execution(
            workflow_id,
            driver,
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(10)).to_rfc3339(),
        )
        .await
        .unwrap());
    store
}

async fn temp_store() -> ExecutionStore {
    let file = NamedTempFile::new().unwrap();
    let path = file.path().to_owned();
    std::mem::forget(file);
    ExecutionStore::open(path.to_str().unwrap()).unwrap()
}

#[tokio::test]
async fn a2a_list_executions_includes_unfinished_planning_records() {
    let store = temp_store().await;
    store
        .create_planning_execution("wf-visible", r#"{"goal":"x"}"#)
        .await
        .unwrap();
    store
        .create_planning_execution("wf-terminal", r#"{"goal":"y"}"#)
        .await
        .unwrap();
    store
        .finish_execution("wf-terminal", ExecutionStatus::Succeeded, Some("{}"), None)
        .await
        .unwrap();
    let records = store.list_executions().await.unwrap();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .any(|record| record.workflow_id == "wf-visible"
            && record.status == ExecutionStatus::Planning));
    assert!(records
        .iter()
        .any(|record| record.workflow_id == "wf-terminal"
            && record.status == ExecutionStatus::Succeeded));
}

#[tokio::test]
async fn planner_attempt_requires_and_reopens_its_durable_workflow_snapshot() {
    let file = NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap().to_owned();
    let store = ExecutionStore::open(&path).unwrap();
    let missing = store
        .begin_attempt(
            planning_owner("missing", "driver-a"),
            target(),
            outbound("msg-1", None, None),
        )
        .await;
    assert!(
        missing.is_err(),
        "planner attempt must not precede workflow creation"
    );

    drop(store);
    let store = create_planning_store(&path, "wf", "driver-a").await;
    let attempt = store
        .begin_attempt(
            planning_owner("wf", "driver-a"),
            target(),
            outbound("msg-1", None, None),
        )
        .await
        .unwrap();
    assert_eq!(attempt.delivery_state, DeliveryState::Prepared);
    drop(store);

    let reopened = ExecutionStore::open(&path).unwrap();
    let saved = reopened
        .load_attempt(&attempt.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.target, target());
    assert_eq!(saved.outbound, outbound("msg-1", None, None));
    assert_eq!(saved.outbound.message.message_id, "msg-1");
    assert_eq!(
        saved.target.credential_ref.as_deref(),
        Some("secret-ref:worker")
    );
    assert!(saved.target.replay_same_message_id);
    assert_eq!(saved.task_id, None);
    assert_eq!(saved.context_id, None);
    assert_eq!(saved.last_remote_state, None);
    assert_eq!(saved.diagnostic, None);
    assert_eq!(saved.delivery_state, DeliveryState::Prepared);
}

#[tokio::test]
async fn planning_workflow_activates_its_validated_dag_atomically() {
    let store = create_planning_store(":memory:", "wf", "driver-a").await;
    let dag = r#"{"nodes":["a","b"]}"#;
    let planner = store
        .begin_attempt(
            planning_owner("wf", "driver-a"),
            target(),
            outbound("planner-message", None, None),
        )
        .await
        .unwrap();
    store
        .mark_potentially_sent(&planner.attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .mark_direct_result_accepted(&planner.attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .commit_output(&planner.attempt_id, "driver-a", json!({"nodes":["a","b"]}))
        .await
        .unwrap();
    let (planning, nodes) = store.load_execution("wf").await.unwrap().unwrap();
    assert_eq!(planning.status, ExecutionStatus::Planning);
    assert!(planning.workflow_spec.is_empty());
    assert!(nodes.is_empty());
    assert_eq!(
        store
            .load_attempt(&planner.attempt_id)
            .await
            .unwrap()
            .unwrap()
            .output,
        Some(json!({"nodes":["a","b"]}))
    );
    store
        .activate_workflow("wf", dag, &["a".into(), "b".into()], "driver-a")
        .await
        .unwrap();
    let (exec, nodes) = store.load_execution("wf").await.unwrap().unwrap();
    assert_eq!(exec.status, ExecutionStatus::Running);
    assert_eq!(exec.workflow_spec, dag);
    assert_eq!(nodes.len(), 2);
    assert!(store
        .activate_workflow("wf", r#"{"nodes":["c"]}"#, &["c".into()], "driver-a")
        .await
        .is_err());
}

fn gate(attempt_id: &str, request_id: &str, deadline: Option<String>) -> GateRequest {
    GateRequest {
        key: GateKey {
            attempt_id: attempt_id.into(),
            identity: GateIdentity::RequestId(request_id.into()),
        },
        kind: "tool_approval".into(),
        prompt: format!("Approve {request_id}?"),
        details: Some(json!({"path":"report.md"})),
        options: vec![
            aether_core::resume::GateOption {
                id: "allow_once".into(),
                label: "Allow once".into(),
            },
            aether_core::resume::GateOption {
                id: "reject".into(),
                label: "Reject".into(),
            },
        ],
        deadline,
    }
}

async fn running_attempt(store: &ExecutionStore, workflow_id: &str, driver: &str) -> String {
    store
        .create_execution(workflow_id, r#"{"nodes":["n"]}"#, "{}", &["n".into()])
        .await
        .unwrap();
    let now = chrono::Utc::now();
    assert!(store
        .claim_execution(
            workflow_id,
            driver,
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(10)).to_rfc3339(),
        )
        .await
        .unwrap());
    store
        .begin_attempt(
            node_owner(workflow_id, "n", driver),
            target(),
            outbound("first-send", None, None),
        )
        .await
        .unwrap()
        .attempt_id
}

fn decision(id: &str) -> GateDecision {
    GateDecision {
        decision: LocalDecision::Option {
            option_id: "allow_once".into(),
            value: None,
            reason: None,
        },
        outbound: outbound(id, Some("remote-task"), Some("remote-context")),
    }
}

#[tokio::test]
async fn a2a_new_remote_gate_closes_the_previous_open_gate_for_that_attempt() {
    let store = temp_store().await;
    let attempt_id = running_attempt(&store, "wf-gates", "driver-a").await;
    store
        .mark_potentially_sent(&attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .bind_remote(&attempt_id, "driver-a", "task", "context")
        .await
        .unwrap();
    let first = gate(&attempt_id, "first-request", None);
    let first_key = first.key.clone();
    store.park(&attempt_id, "driver-a", first).await.unwrap();
    let next = gate(&attempt_id, "second-request", None);
    store.park(&attempt_id, "driver-a", next).await.unwrap();
    let pending = store.list_pending_gates("wf-gates").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].request.key.identity,
        GateIdentity::RequestId("second-request".into())
    );
    assert_eq!(
        store.load_gate(&first_key).await.unwrap().unwrap().state,
        aether_core::GateState::Expired
    );
}

#[tokio::test]
async fn competing_decisions_claim_one_gate_and_a_later_gate_is_distinct() {
    let file = NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap().to_owned();
    let store = ExecutionStore::open(&path).unwrap();
    let attempt_id = running_attempt(&store, "wf", "driver-a").await;
    store
        .mark_potentially_sent(&attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .bind_remote(&attempt_id, "driver-a", "remote-task", "remote-context")
        .await
        .unwrap();
    let first = gate(&attempt_id, "request-1", None);
    let key = first.key.clone();
    store
        .park(&attempt_id, "driver-a", first.clone())
        .await
        .unwrap();
    // Re-polling one remote prompt returns the same open gate.
    assert_eq!(
        store
            .park(&attempt_id, "driver-a", first)
            .await
            .unwrap()
            .request
            .key,
        key
    );

    let left = store.record_decision(key.clone(), decision("reply-a"));
    let right = store.record_decision(key.clone(), decision("reply-b"));
    let (left, right) = tokio::join!(left, right);
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    assert_eq!(store.list_pending_gates("wf").await.unwrap().len(), 0);
    let decided = store.load_gate(&key).await.unwrap().unwrap();
    assert_eq!(
        decided.outbox_state,
        Some(aether_core::OutboxState::Pending)
    );
    let saved_decision = decided.decision.unwrap();
    assert!(matches!(
        saved_decision.outbound.message.message_id.as_str(),
        "reply-a" | "reply-b"
    ));
    assert_eq!(
        saved_decision.outbound.message.task_id.as_deref(),
        Some("remote-task")
    );
    assert_eq!(
        saved_decision.outbound.message.context_id.as_deref(),
        Some("remote-context")
    );
    assert_eq!(store.list_pending_outbox("wf").await.unwrap().len(), 1);
    drop(store);
    let store = ExecutionStore::open(&path).unwrap();
    let reopened_gate = store.load_gate(&key).await.unwrap().unwrap();
    assert_eq!(
        reopened_gate.decision.unwrap().outbound,
        saved_decision.outbound
    );
    store
        .mark_decision_potentially_sent(&key, "driver-a")
        .await
        .unwrap();
    store
        .mark_decision_delivery_unknown(&key, "driver-a")
        .await
        .unwrap();
    store.rearm_decision_replay(&key, "driver-a").await.unwrap();
    store
        .mark_decision_accepted(&key, "driver-a")
        .await
        .unwrap();
    assert!(store.list_pending_outbox("wf").await.unwrap().is_empty());

    let next = gate(&attempt_id, "request-2", None);
    let next_key = next.key.clone();
    store.park(&attempt_id, "driver-a", next).await.unwrap();
    let pending = store.list_pending_gates("wf").await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request.key, next_key);
    assert_ne!(key, next_key);
}

#[tokio::test]
async fn expired_execution_gate_deadline_fails_its_attempt_and_node() {
    let store = temp_store().await;
    let attempt_id = running_attempt(&store, "wf-expiry", "driver-a").await;
    store
        .park(
            &attempt_id,
            "driver-a",
            gate(
                &attempt_id,
                "expired-request",
                Some("2000-01-01T00:00:00+00:00".into()),
            ),
        )
        .await
        .unwrap();
    let expired = store
        .expire_gates("2030-01-01T00:00:00+00:00")
        .await
        .unwrap();
    assert_eq!(expired, vec![("wf-expiry".into(), "n".into())]);
    let gate = store
        .load_gate(&gate(&attempt_id, "expired-request", None).key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(gate.state, aether_core::GateState::Expired);
    assert_eq!(
        store
            .load_attempt(&attempt_id)
            .await
            .unwrap()
            .unwrap()
            .delivery_state,
        DeliveryState::Terminal
    );
    let (execution, nodes) = store.load_execution("wf-expiry").await.unwrap().unwrap();
    assert_eq!(execution.status, ExecutionStatus::Failed);
    assert_eq!(nodes[0].status, aether_core::NodeStatus::Failed);
}

#[tokio::test]
async fn terminal_status_write_is_fenced_to_the_active_driver() {
    let store = temp_store().await;
    store
        .create_execution("wf-fence", "{}", "{}", &["n".into()])
        .await
        .unwrap();
    let now = chrono::Utc::now();
    assert!(store
        .claim_execution(
            "wf-fence",
            "driver-a",
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(2)).to_rfc3339(),
        )
        .await
        .unwrap());
    assert!(store
        .finish_execution_fenced(
            "wf-fence",
            "driver-stale",
            ExecutionStatus::Failed,
            None,
            Some("stale"),
        )
        .await
        .is_err());
    assert_eq!(
        store
            .load_execution("wf-fence")
            .await
            .unwrap()
            .unwrap()
            .0
            .status,
        ExecutionStatus::Running
    );
    store
        .finish_execution_fenced(
            "wf-fence",
            "driver-a",
            ExecutionStatus::Succeeded,
            Some("{}"),
            None,
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn accepted_attempt_reopens_with_original_target_binding_body_and_remote_state() {
    let file = NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap().to_owned();
    let store = ExecutionStore::open(&path).unwrap();
    store
        .create_execution("wf", r#"{"nodes":["n"]}"#, "{}", &["n".into()])
        .await
        .unwrap();
    let now = chrono::Utc::now();
    assert!(store
        .claim_execution(
            "wf",
            "driver-a",
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(5)).to_rfc3339(),
        )
        .await
        .unwrap());
    let attempt = store
        .begin_attempt(
            node_owner("wf", "n", "driver-a"),
            target(),
            outbound("first-message", None, None),
        )
        .await
        .unwrap();
    store
        .mark_potentially_sent(&attempt.attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .mark_delivery_unknown(&attempt.attempt_id, "driver-a", "connection dropped")
        .await
        .unwrap();
    store
        .rearm_attempt_replay(&attempt.attempt_id, "driver-a")
        .await
        .unwrap();
    assert_eq!(
        store
            .load_attempt(&attempt.attempt_id)
            .await
            .unwrap()
            .unwrap()
            .outbound,
        outbound("first-message", None, None)
    );
    store
        .mark_delivery_unknown(&attempt.attempt_id, "driver-a", "connection dropped")
        .await
        .unwrap();
    store
        .bind_remote(
            &attempt.attempt_id,
            "driver-a",
            "task-exact",
            "context-exact",
        )
        .await
        .unwrap();
    store
        .update_remote_state(&attempt.attempt_id, "driver-a", "working")
        .await
        .unwrap();
    drop(store);

    let reopened = ExecutionStore::open(&path).unwrap();
    let saved = reopened
        .load_attempt(&attempt.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.target, target());
    assert_eq!(saved.outbound, outbound("first-message", None, None));
    assert_eq!(
        saved.target.credential_ref.as_deref(),
        Some("secret-ref:worker")
    );
    assert!(saved.target.replay_same_message_id);
    assert_eq!(saved.task_id.as_deref(), Some("task-exact"));
    assert_eq!(saved.context_id.as_deref(), Some("context-exact"));
    assert_eq!(saved.delivery_state, DeliveryState::Accepted);
    assert_eq!(saved.diagnostic.as_deref(), Some("connection dropped"));
    assert_eq!(saved.last_remote_state.as_deref(), Some("working"));
}

#[tokio::test]
async fn only_one_competing_driver_claims_a_workflow() {
    let store = temp_store().await;
    store.create_execution("wf", "{}", "{}", &[]).await.unwrap();
    let now = chrono::Utc::now();
    let now_string = now.to_rfc3339();
    let expiry = (now + chrono::Duration::minutes(5)).to_rfc3339();
    let (left, right) = tokio::join!(
        store.claim_execution("wf", "driver-a", &now_string, &expiry),
        store.claim_execution("wf", "driver-b", &now_string, &expiry),
    );
    assert_eq!(usize::from(left.unwrap()) + usize::from(right.unwrap()), 1);
}

#[tokio::test]
async fn uncertain_delivery_cannot_be_replayed_without_saved_opt_in() {
    let store = temp_store().await;
    store
        .create_execution("wf", r#"{"nodes":["n"]}"#, "{}", &["n".into()])
        .await
        .unwrap();
    let now = chrono::Utc::now();
    store
        .claim_execution(
            "wf",
            "driver-a",
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(5)).to_rfc3339(),
        )
        .await
        .unwrap();
    let mut no_replay = target();
    no_replay.replay_same_message_id = false;
    let attempt = store
        .begin_attempt(
            node_owner("wf", "n", "driver-a"),
            no_replay,
            outbound("message-1", None, None),
        )
        .await
        .unwrap();
    store
        .mark_potentially_sent(&attempt.attempt_id, "driver-a")
        .await
        .unwrap();
    store
        .mark_delivery_unknown(&attempt.attempt_id, "driver-a", "lost response")
        .await
        .unwrap();
    assert!(store
        .rearm_attempt_replay(&attempt.attempt_id, "driver-a")
        .await
        .is_err());
    assert_eq!(
        store
            .load_attempt(&attempt.attempt_id)
            .await
            .unwrap()
            .unwrap()
            .delivery_state,
        DeliveryState::DeliveryUnknown
    );
}

#[tokio::test]
async fn incompatible_execution_schema_is_rejected_without_modifying_old_rows() {
    let file = NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap();
    {
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.execute_batch("CREATE TABLE legacy_execution(id TEXT PRIMARY KEY); INSERT INTO legacy_execution VALUES('keep');")
            .unwrap();
    }
    assert!(ExecutionStore::open(path).is_err());
    let conn = rusqlite::Connection::open(path).unwrap();
    let id: String = conn
        .query_row("SELECT id FROM legacy_execution", [], |row| row.get(0))
        .unwrap();
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(id, "keep");
    assert_eq!(version, 0);
}

#[tokio::test]
async fn terminal_failure_persists_diagnostic_separately_and_is_stable() {
    let store = temp_store().await;
    let attempt_id = running_attempt(&store, "wf", "driver-a").await;
    store
        .record_terminal_failure(
            &attempt_id,
            "driver-a",
            "remote task failed",
            Some("failed"),
        )
        .await
        .unwrap();
    store
        .record_terminal_failure(
            &attempt_id,
            "driver-a",
            "remote task failed",
            Some("failed"),
        )
        .await
        .unwrap();
    let attempt = store.load_attempt(&attempt_id).await.unwrap().unwrap();
    assert_eq!(attempt.delivery_state, DeliveryState::Terminal);
    assert_eq!(attempt.diagnostic.as_deref(), Some("remote task failed"));
    assert_eq!(attempt.last_remote_state.as_deref(), Some("failed"));
    let (execution, nodes) = store.load_execution("wf").await.unwrap().unwrap();
    assert_eq!(execution.status, ExecutionStatus::Failed);
    assert_eq!(nodes[0].status, aether_core::NodeStatus::Failed);
}

#[tokio::test]
async fn expired_gate_racing_a_click_has_exactly_one_transition() {
    let store = temp_store().await;
    let attempt_id = running_attempt(&store, "wf", "driver-a").await;
    let deadline = (chrono::Utc::now() + chrono::Duration::milliseconds(100)).to_rfc3339();
    let req = gate(&attempt_id, "request-1", Some(deadline));
    let key = req.key.clone();
    store.park(&attempt_id, "driver-a", req).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(110)).await;

    let now = chrono::Utc::now().to_rfc3339();
    let expire = store.expire_gate(&key, &now);
    let decide = async {
        store
            .record_decision(key.clone(), decision("reply"))
            .await
            .is_ok()
    };
    let (expired, decided) = tokio::join!(expire, decide);
    let expired = expired.unwrap();
    let gate = store.load_gate(&key).await.unwrap().unwrap();
    match gate.state {
        aether_core::resume::GateState::Expired => {
            assert!(gate.decision.is_none());
            assert!(!decided);
            // Either the explicit expiry writer or the click's deadline check
            // may close an already-expired gate; both are one terminal change.
        }
        aether_core::resume::GateState::Decided => {
            assert!(gate.decision.is_some());
            assert!(!expired);
        }
        aether_core::resume::GateState::Open => panic!("expired gate remained open"),
    }
}

#[tokio::test]
async fn stale_driver_cannot_bind_and_output_commits_with_node_completion() {
    let store = temp_store().await;
    let attempt_id = running_attempt(&store, "wf", "driver-old").await;
    assert!(store
        .claim_execution(
            "wf",
            "driver-new",
            "2999-01-01T00:00:00+00:00",
            "2999-01-01T00:10:00+00:00",
        )
        .await
        .unwrap());
    assert!(store
        .bind_remote(&attempt_id, "driver-old", "stale-task", "stale-context")
        .await
        .is_err());

    store
        .begin_attempt(
            node_owner("wf", "n", "driver-new"),
            target(),
            outbound("retry-msg", None, None),
        )
        .await
        .unwrap();
    let attempts = store.list_attempts("wf").await.unwrap();
    let latest = attempts.last().unwrap();
    store
        .mark_potentially_sent(&latest.attempt_id, "driver-new")
        .await
        .unwrap();
    store
        .mark_direct_result_accepted(&latest.attempt_id, "driver-new")
        .await
        .unwrap();
    store
        .commit_output(&latest.attempt_id, "driver-new", json!({"answer": 42}))
        .await
        .unwrap();
    let (_, nodes) = store.load_execution("wf").await.unwrap().unwrap();
    let node = nodes.iter().find(|node| node.node_id == "n").unwrap();
    assert_eq!(node.status, aether_core::NodeStatus::Done);
    assert_eq!(
        serde_json::from_str::<Value>(node.output.as_deref().unwrap()).unwrap(),
        json!({"answer":42})
    );
    let completed = store
        .load_attempt(&latest.attempt_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.delivery_state, DeliveryState::Terminal);
    assert_eq!(completed.output, Some(json!({"answer":42})));
}
