//! Planner-driven A2A workflow example. Agent services are registered through
//! Aether's operator API before the durable orchestrator accepts the goal.

use aether_core::card_registry::{CardRegistry, RegistryPolicy, RegistryStore};
use aether_core::{ExecutionStore, Orchestrator, Outcome};
use aether_dashboard::{AppState, DashboardConfig};

const AGENTS: [(&str, u16); 6] = [
    ("planner", 9101),
    ("gather_context", 9102),
    ("analyze_pros", 9103),
    ("analyze_cons", 9104),
    ("assess_cost", 9105),
    ("synthesize", 9106),
];

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let registry_url =
        std::env::var("AETHER_REGISTRY_URL").unwrap_or_else(|_| "http://127.0.0.1:7070".into());
    let registration_client = reqwest::Client::new();
    for (_, port) in AGENTS {
        let card_url = format!("http://127.0.0.1:{port}/.well-known/agent-card.json");
        let mut request = registration_client
            .post(format!("{registry_url}/registry/agents"))
            .json(&serde_json::json!({"card_url":card_url}));
        if let Ok(token) = std::env::var("AETHER_REGISTRY_TOKEN") {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .unwrap_or_else(|e| panic!("register {card_url}: {e}"));
        assert!(
            response.status().is_success(),
            "register {card_url}: {}",
            response.status()
        );
    }

    let db_path = std::env::var("AETHER_DB_PATH").unwrap_or_else(|_| "aether.db".into());
    let registry_store = RegistryStore::open(&db_path).expect("registry store");
    let registry = CardRegistry::new(
        registry_store,
        RegistryPolicy {
            allow_loopback_http: true,
            ..RegistryPolicy::default()
        },
    );
    let execution_path =
        std::env::var("AETHER_EXEC_DB_PATH").unwrap_or_else(|_| "llm-planner-executions.db".into());
    let execution_store = ExecutionStore::open(&execution_path).expect("execution store");
    let orchestrator = Orchestrator::new(registry, execution_store)
        .with_env_credentials()
        .expect("credential references");
    let dashboard_port = std::env::var("AETHER_DASHBOARD_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(7701);
    let dashboard = aether_dashboard::start(
        AppState::new(orchestrator.clone()),
        DashboardConfig {
            port: dashboard_port,
            auth_token: std::env::var("AETHER_DASHBOARD_TOKEN").ok(),
        },
    )
    .await
    .expect("start Aether dashboard");

    let goal = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "Should we migrate our API from REST to gRPC?".to_string());
    println!("Goal: {goal}\n");
    match orchestrator
        .submit_with_id(uuid::Uuid::new_v4(), serde_json::json!({"input":goal}))
        .await
    {
        Outcome::Success(value) => {
            let text = value
                .get("synthesize")
                .and_then(|node| node.get("output"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            println!("=== Synthesis ===\n\n{text}\n");
        }
        Outcome::Failed { node, error } => {
            eprintln!("Workflow failed at '{node}': {error}");
            std::process::exit(1);
        }
        Outcome::Timeout { node } => {
            eprintln!("Workflow timed out at '{node}'");
            std::process::exit(1);
        }
        Outcome::Suspended { workflow_id } => {
            println!("Workflow {workflow_id} is waiting for a decision. Resume it at http://{dashboard}.");
        }
    }
}
