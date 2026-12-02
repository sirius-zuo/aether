//! Programmatic A2A pipeline using the operator card registry.

use std::time::Duration;

use aether_core::card_registry::{CardRegistry, RegistryPolicy, RegistryStore};
use aether_core::orchestrator::Orchestrator;
use aether_core::workflow::ProgrammaticWorkflow;
use aether_core::{ExecutionStore, Outcome};
use aether_dashboard::{AppState, DashboardConfig};
use serde_json::json;
use tracing::info;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let registry_base =
        std::env::var("AETHER_REGISTRY_URL").unwrap_or_else(|_| "http://127.0.0.1:7070".into());
    let analyst_url = std::env::var("ANALYST_CARD_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8080/.well-known/agent-card.json".into());
    let writer_url = std::env::var("WRITER_CARD_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8081/.well-known/agent-card.json".into());
    let client = reqwest::Client::new();
    for card_url in [&analyst_url, &writer_url] {
        let mut request = client
            .post(format!("{registry_base}/registry/agents"))
            .json(&json!({"card_url":card_url}));
        if let Ok(token) = std::env::var("AETHER_REGISTRY_TOKEN") {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .unwrap_or_else(|error| panic!("register {card_url}: {error}"));
        assert!(
            response.status().is_success(),
            "registry rejected {card_url}: {}",
            response.status()
        );
    }

    let db_path = std::env::var("AETHER_DB_PATH").unwrap_or_else(|_| "aether.db".into());
    let registry = CardRegistry::new(
        RegistryStore::open(&db_path).expect("registry store"),
        RegistryPolicy {
            allow_loopback_http: true,
            ..RegistryPolicy::default()
        },
    );
    let execution_path = std::env::var("AETHER_EXEC_DB_PATH")
        .unwrap_or_else(|_| "agentverse-pipeline-executions.db".into());
    let orchestrator = Orchestrator::new(
        registry,
        ExecutionStore::open(&execution_path).expect("execution store"),
    )
    .with_env_credentials()
    .expect("credential references");
    let app_state = AppState::new(orchestrator.clone());
    let dashboard_port = std::env::var("AETHER_DASHBOARD_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(7700);
    let addr = aether_dashboard::start(
        app_state,
        DashboardConfig {
            port: dashboard_port,
            auth_token: None,
        },
    )
    .await
    .expect("dashboard server");
    info!(dashboard = %addr, "Aether dashboard ready");

    let workflow = ProgrammaticWorkflow::new(
        aether_core::DagSpec::parse(&json!({"nodes":[
            {"id":"analyst","capability":"analyze","depends_on":[]},
            {"id":"writer","capability":"write","depends_on":["analyst"]}
        ]}))
        .expect("programmatic DAG"),
    );
    let prompt = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "Explain how Aether orchestrates agents.".into());
    println!("Prompt: {prompt}\n");
    match orchestrator
        .submit_programmatic(uuid::Uuid::new_v4(), workflow, json!({"message":prompt}))
        .await
    {
        Outcome::Success(result) => {
            println!("Result:\n{}", result.get("writer").unwrap_or(&result))
        }
        Outcome::Failed { node, error } => {
            eprintln!("Pipeline failed at '{node}': {error}");
            std::process::exit(1);
        }
        Outcome::Timeout { node } => {
            eprintln!("Pipeline timed out at '{node}'");
            std::process::exit(1);
        }
        Outcome::Suspended { workflow_id } => {
            println!("Pipeline {workflow_id} is waiting for input; answer it from the dashboard.")
        }
    }
    tokio::time::sleep(Duration::from_secs(60)).await;
}
