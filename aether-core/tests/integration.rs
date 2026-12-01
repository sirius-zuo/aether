use aether_core::card_registry::{CardRegistry, RegistryPolicy, RegistryStore};
use aether_core::orchestrator::Orchestrator;
use aether_core::{ExecutionStore, Outcome};
use axum::{
    extract::{Json, State},
    routing::{get, post},
    Router,
};
use serde_json::{json, Value};
use std::time::Duration;
use tempfile::NamedTempFile;
use tokio::net::TcpListener;

#[tokio::test]
async fn a2a_accept_before_dispatch_survives_workflow_lookup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = format!("http://{addr}/rpc");
    let card = json!({
        "name":"combined",
        "supportedInterfaces":[{"url":endpoint,"protocolBinding":"JSONRPC","protocolVersion":"1.0"}],
        "defaultInputModes":["application/json"], "defaultOutputModes":["application/json"],
        "skills":[{"id":"plan","name":"plan","inputModes":["application/json"],"outputModes":["application/json"]},
                   {"id":"work","name":"work","inputModes":["application/json"],"outputModes":["application/json"]}]
    });
    let card_state = card.clone();
    let app = Router::new()
        .route("/card", get(move || { let value = card_state.clone(); async move { Json(value) } }))
        .route("/rpc", post(|State(_): State<()>, Json(request): Json<Value>| async move {
            let id = request["id"].clone();
            let prompt = request["params"]["message"]["parts"][0]["text"].as_str().unwrap_or("");
            let result = if prompt.starts_with("Return exactly") {
                json!({"message":{"messageId":"planner-result","role":"ROLE_AGENT","parts":[{"data":{"nodes":[{"id":"work","capability":"work","depends_on":[]}]}}]}})
            } else { json!({"message":{"messageId":"worker-result","role":"ROLE_AGENT","parts":[{"text":"integrated"}]}}) };
            Json(json!({"jsonrpc":"2.0","id":id,"result":result}))
        })).with_state(());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let card_file = NamedTempFile::new().unwrap();
    let card_path = card_file.path().to_owned();
    std::mem::forget(card_file);
    let exec_file = NamedTempFile::new().unwrap();
    let exec_path = exec_file.path().to_owned();
    std::mem::forget(exec_file);
    let registry = CardRegistry::new(
        RegistryStore::open(card_path.to_str().unwrap()).unwrap(),
        RegistryPolicy {
            allow_loopback_http: true,
            ..RegistryPolicy::default()
        },
    );
    registry
        .register_or_refresh(&format!("http://{addr}/card"))
        .await
        .unwrap();
    let exec = ExecutionStore::open(exec_path.to_str().unwrap()).unwrap();
    let orchestrator = Orchestrator::new(registry, exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    orchestrator
        .accept_goal(workflow_id, json!({"goal":"go"}))
        .await
        .unwrap();
    let before = exec
        .load_execution(&workflow_id.to_string())
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(before.status, aether_core::ExecutionStatus::Planning);

    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        orchestrator.drive_accepted(workflow_id),
    )
    .await
    .unwrap();
    assert!(
        matches!(outcome, Outcome::Success(ref value) if value["work"] == "integrated"),
        "{outcome:?}"
    );
    let recovered = exec
        .load_execution(&workflow_id.to_string())
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(recovered.status, aether_core::ExecutionStatus::Succeeded);
}
