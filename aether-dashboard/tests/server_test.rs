use aether_core::a2a_client::{AgentInterface, Message, Part, SendMessageRequest};
use aether_core::card_registry::{CardRegistry, RegistryPolicy, RegistryStore, ResolvedInterface};
use aether_core::execution_store::{AttemptOwner, AttemptScope, ExecutionStore};
use aether_core::orchestrator::Orchestrator;
use aether_core::resume::{GateIdentity, GateKey, GateOption, GateRequest, LocalDecision};
use aether_core::GateDecisionInput;
use aether_dashboard::{AppState, DashboardConfig};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

fn temp_db(prefix: &str) -> String {
    static C: AtomicU64 = AtomicU64::new(0);
    let n = C.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!("{prefix}-{}-{n}.db", std::process::id()))
        .to_str()
        .unwrap()
        .to_string()
}

fn orchestrator(registry_path: &str, execution_path: &str) -> Orchestrator {
    let registry = CardRegistry::new(
        RegistryStore::open(registry_path).unwrap(),
        RegistryPolicy::default(),
    );
    Orchestrator::new(registry, ExecutionStore::open(execution_path).unwrap())
}

fn target() -> ResolvedInterface {
    ResolvedInterface {
        registration_id: "registration-1".into(),
        card_url: "http://127.0.0.1:9/card".into(),
        name: "test-agent".into(),
        skill_ids: vec!["work".into()],
        interface: AgentInterface {
            url: "http://127.0.0.1:9/a2a".into(),
            protocol_binding: "JSONRPC".into(),
            protocol_version: "1.0".into(),
            tenant: None,
        },
        credential_ref: None,
        replay_same_message_id: false,
    }
}

async fn seed_gate(
    store: &ExecutionStore,
    workflow_id: &str,
    node_id: &str,
    typed: bool,
    deadline: Option<String>,
) -> GateKey {
    let graph = json!({"nodes":[{"id":node_id,"agent":"test-agent","depends_on":[]}]});
    store
        .create_execution(workflow_id, &graph.to_string(), "{}", &[node_id.into()])
        .await
        .unwrap();
    let driver = format!("driver-{node_id}");
    let now = chrono::Utc::now();
    assert!(store
        .claim_execution(
            workflow_id,
            &driver,
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(5)).to_rfc3339()
        )
        .await
        .unwrap());
    let mut outbound =
        SendMessageRequest::new(Message::user(vec![Part::data(json!({"input":"x"}))]));
    outbound.message.message_id = uuid::Uuid::new_v4().to_string();
    let attempt = store
        .begin_attempt(
            AttemptOwner {
                workflow_id: workflow_id.into(),
                driver_id: driver.clone(),
                scope: AttemptScope::Node {
                    node_id: node_id.into(),
                },
            },
            target(),
            outbound,
        )
        .await
        .unwrap();
    store
        .mark_potentially_sent(&attempt.attempt_id, &driver)
        .await
        .unwrap();
    store
        .bind_remote(
            &attempt.attempt_id,
            &driver,
            "remote-task",
            "remote-context",
        )
        .await
        .unwrap();
    let key = GateKey {
        attempt_id: attempt.attempt_id,
        identity: GateIdentity::RequestId(format!("request-{node_id}")),
    };
    let request = GateRequest {
        key: key.clone(),
        kind: if typed { "approval" } else { "text" }.into(),
        prompt: if typed {
            "Approve the modified JSON?"
        } else {
            "What should the worker do?"
        }
        .into(),
        details: Some(json!({"node_id":node_id})),
        options: if typed {
            vec![
                GateOption {
                    id: "allow_exact".into(),
                    label: "Allow once".into(),
                },
                GateOption {
                    id: "deny_exact".into(),
                    label: "Reject".into(),
                },
            ]
        } else {
            vec![]
        },
        deadline,
    };
    store.park(&key.attempt_id, &driver, request).await.unwrap();
    store.release_execution(workflow_id, &driver).await.unwrap();
    key
}

async fn start_server(state: std::sync::Arc<AppState>) -> u16 {
    aether_dashboard::start(
        state,
        DashboardConfig {
            port: 0,
            auth_token: None,
        },
    )
    .await
    .unwrap()
    .port()
}

#[tokio::test]
async fn a2a_restart_loads_durable_status_pending_option_ids_and_text_prompt() {
    let registry_path = temp_db("aether-dash-a2a-reg");
    let execution_path = temp_db("aether-dash-a2a-exec");
    let store = ExecutionStore::open(&execution_path).unwrap();
    let workflow_id = uuid::Uuid::new_v4().to_string();
    let option_key = seed_gate(&store, &workflow_id, "review", true, None).await;
    let text_workflow_id = uuid::Uuid::new_v4().to_string();
    seed_gate(&store, &text_workflow_id, "message", false, None).await;
    drop(store);

    // A fresh server and engine must rebuild the pending view from the reopened DB.
    let state = AppState::new(orchestrator(&registry_path, &execution_path));
    let port = start_server(state).await;
    let workflows: Vec<Value> = reqwest::get(format!("http://127.0.0.1:{port}/api/workflows"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(workflows
        .iter()
        .any(|workflow| workflow["workflow_id"] == workflow_id));
    assert!(workflows
        .iter()
        .any(|workflow| workflow["workflow_id"] == text_workflow_id));
    let response = reqwest::get(format!(
        "http://127.0.0.1:{port}/api/workflows/{workflow_id}/requests"
    ))
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    let requests: Vec<Value> = response.json().await.unwrap();
    assert_eq!(requests.len(), 1);
    let approval = requests
        .iter()
        .find(|item| item["request"]["key"]["attempt_id"] == option_key.attempt_id)
        .unwrap();
    assert_eq!(approval["request"]["options"][0]["id"], "allow_exact");
    assert_eq!(approval["request"]["options"][1]["id"], "deny_exact");
    let text_requests: Vec<Value> = reqwest::get(format!(
        "http://127.0.0.1:{port}/api/workflows/{text_workflow_id}/requests"
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(
        text_requests[0]["request"]["prompt"],
        "What should the worker do?"
    );
    let workflow: Value = reqwest::get(format!(
        "http://127.0.0.1:{port}/api/workflows/{workflow_id}"
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(workflow["status"], "suspended");
    assert_eq!(workflow["nodes"][0]["node_id"], "review");
    let graph = reqwest::get(format!(
        "http://127.0.0.1:{port}/api/workflows/{workflow_id}/graph"
    ))
    .await
    .unwrap()
    .text()
    .await
    .unwrap();
    assert!(graph.contains("graph TD") && graph.contains("review"));
}

#[tokio::test]
async fn a2a_resume_records_validated_human_decision_and_rejects_second_click() {
    let registry_path = temp_db("aether-dash-click-reg");
    let execution_path = temp_db("aether-dash-click-exec");
    let store = ExecutionStore::open(&execution_path).unwrap();
    let workflow_id = uuid::Uuid::new_v4().to_string();
    let key = seed_gate(&store, &workflow_id, "review", true, None).await;
    drop(store);
    let port = start_server(AppState::new(orchestrator(&registry_path, &execution_path))).await;
    let url = format!("http://127.0.0.1:{port}/api/workflows/{workflow_id}/resume");
    let body = json!({ "node_id":"review", "gate_key":key, "input": {
        "type":"option", "option_id":"deny_exact", "value":{"approved":false,"scope":"one"}, "reason":"policy rejection"
    }});
    let client = reqwest::Client::new();
    let first = client.post(&url).json(&body).send().await.unwrap();
    assert_eq!(first.status(), 200);
    let second = client.post(&url).json(&body).send().await.unwrap();
    assert_eq!(second.status(), 409);

    let saved = ExecutionStore::open(&execution_path)
        .unwrap()
        .load_gate(&key)
        .await
        .unwrap()
        .unwrap();
    let decision = saved.decision.unwrap();
    assert_eq!(
        decision.decision,
        LocalDecision::Option {
            option_id: "deny_exact".into(),
            value: Some(json!({"approved":false,"scope":"one"})),
            reason: Some("policy rejection".into())
        }
    );
}

#[tokio::test]
async fn a2a_resume_rejects_a_gate_scoped_to_another_workflow() {
    let registry_path = temp_db("aether-dash-scope-reg");
    let execution_path = temp_db("aether-dash-scope-exec");
    let store = ExecutionStore::open(&execution_path).unwrap();
    let workflow_a = uuid::Uuid::new_v4().to_string();
    let workflow_b = uuid::Uuid::new_v4().to_string();
    let key_a = seed_gate(&store, &workflow_a, "review-a", true, None).await;
    seed_gate(&store, &workflow_b, "review-b", true, None).await;
    drop(store);

    let port = start_server(AppState::new(orchestrator(&registry_path, &execution_path))).await;
    let response = reqwest::Client::new()
        .post(format!(
            "http://127.0.0.1:{port}/api/workflows/{workflow_b}/resume"
        ))
        .json(&json!({
            "node_id":"review-a", "gate_key":key_a.clone(),
            "input":{"type":"option","option_id":"allow_exact"}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 409);
    let gate = ExecutionStore::open(&execution_path)
        .unwrap()
        .load_gate(&key_a)
        .await
        .unwrap()
        .unwrap();
    assert!(
        gate.decision.is_none(),
        "cross-workflow request must not decide gate"
    );
}

#[tokio::test]
async fn a2a_rejects_malformed_and_expired_gate_submissions() {
    let registry_path = temp_db("aether-dash-expired-reg");
    let execution_path = temp_db("aether-dash-expired-exec");
    let store = ExecutionStore::open(&execution_path).unwrap();
    let workflow_id = uuid::Uuid::new_v4().to_string();
    let deadline = (chrono::Utc::now() - chrono::Duration::minutes(1)).to_rfc3339();
    let key = seed_gate(&store, &workflow_id, "review", true, Some(deadline)).await;
    drop(store);
    let port = start_server(AppState::new(orchestrator(&registry_path, &execution_path))).await;
    let url = format!("http://127.0.0.1:{port}/api/workflows/{workflow_id}/resume");
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .post(&url)
            .body("not json")
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    let response = client.post(&url).json(&json!({ "node_id":"review", "gate_key":key, "input": GateDecisionInput::Option { option_id:"deny_exact".into(), value:None, reason:Some("expired".into()) } })).send().await.unwrap();
    assert_eq!(response.status(), 409);
    let repeated = client.post(&url).json(&json!({ "node_id":"review", "gate_key":key, "input": GateDecisionInput::Option { option_id:"deny_exact".into(), value:None, reason:None } })).send().await.unwrap();
    assert_eq!(repeated.status(), 409);
}
