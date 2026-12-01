use aether_core::card_registry::{CardRegistry, RegistryPolicy, RegistryStore};
use aether_core::orchestrator::Orchestrator;
use aether_mcp::engine::McpEngine;
use aether_mcp::job::JobState;
use std::time::Duration;

fn temp_db(prefix: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static C: AtomicU64 = AtomicU64::new(0);
    let n = C.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir()
        .join(format!("{prefix}-{}-{n}.db", std::process::id()))
        .to_str()
        .unwrap()
        .to_string()
}

fn engine(registry_path: &str, execution_path: &str) -> McpEngine {
    let registry = CardRegistry::new(
        RegistryStore::open(registry_path).unwrap(),
        RegistryPolicy::default(),
    );
    let execution = aether_core::ExecutionStore::open(execution_path).unwrap();
    McpEngine::new(Orchestrator::new(registry, execution))
}

#[tokio::test]
async fn a2a_submit_persists_workflow_and_result_survives_engine_restart() {
    let registry_path = temp_db("aether-mcp-a2a-reg");
    let execution_path = temp_db("aether-mcp-a2a-exec");
    let first = engine(&registry_path, &execution_path);

    let id = first
        .submit_goal(serde_json::json!({ "goal": "durable" }))
        .await
        .unwrap();
    let saved = aether_core::ExecutionStore::open(&execution_path)
        .unwrap()
        .load_execution(&id.to_string())
        .await
        .unwrap();
    assert!(
        saved.is_some(),
        "acceptance must be durable before returning"
    );
    drop(first);

    let restarted = engine(&registry_path, &execution_path);
    let mut result = restarted.get_result(id).await.unwrap();
    for _ in 0..50 {
        if matches!(result, Some(JobState::Done { .. })) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        result = restarted.get_result(id).await.unwrap();
    }
    assert!(
        matches!(
            result,
            Some(JobState::Done {
                result: aether_core::Outcome::Failed { .. }
            })
        ),
        "got {result:?}"
    );
}
