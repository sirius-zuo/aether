//! aether-mcp — exposes aether goal dispatch over MCP (stdio or HTTP).

use std::net::SocketAddr;

use aether_core::card_registry::{CardRegistry, DestinationConfig, RegistryPolicy, RegistryStore};
use aether_core::orchestrator::Orchestrator;
use aether_mcp::engine::McpEngine;
use aether_mcp::{http, stdio};
use std::collections::HashSet;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let db_path = std::env::var("AETHER_DB_PATH").unwrap_or_else(|_| "aether.db".to_string());
    let transport = std::env::var("AETHER_MCP_TRANSPORT").unwrap_or_else(|_| "stdio".to_string());
    let port: u16 = std::env::var("AETHER_MCP_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(7800);

    // Durable execution store. Runs are checkpointed here across restarts, but
    // recovery is operator-driven (Orchestrator::recoverable / recover) — this
    // binary never auto-recovers, so a crash leaves orphaned rows until an
    // operator inspects and recovers them.
    let exec_db_path =
        std::env::var("AETHER_EXEC_DB_PATH").unwrap_or_else(|_| "aether-executions.db".to_string());
    let store = RegistryStore::open(&db_path).expect("open registry store");
    let allowed_origins = std::env::var("AETHER_ALLOWED_CARD_ORIGINS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(str::to_owned)
        .collect::<HashSet<_>>();
    let destinations = std::env::var("AETHER_DESTINATION_CONFIG_JSON")
        .ok()
        .map(|json| serde_json::from_str::<Vec<DestinationConfig>>(&json))
        .transpose()
        .expect("parse AETHER_DESTINATION_CONFIG_JSON")
        .unwrap_or_default();
    let registry = CardRegistry::new(
        store,
        RegistryPolicy {
            allowed_origins,
            allow_loopback_http: std::env::var("AETHER_ALLOW_LOOPBACK_HTTP")
                .map(|value| value.eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            destinations,
            failure_threshold: std::env::var("AETHER_CARD_FAILURE_THRESHOLD")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(3),
            management_token: std::env::var("AETHER_REGISTRY_TOKEN").ok(),
        },
    );
    let execution_store =
        aether_core::ExecutionStore::open(&exec_db_path).expect("open execution store");
    let orchestrator = Orchestrator::new(registry, execution_store)
        .with_env_credentials()
        .expect("load AETHER_CREDENTIALS_JSON");
    let engine = McpEngine::new(orchestrator);

    // Operator subcommand: `aether-mcp expire-gates` runs one gate sweep and exits.
    if std::env::args().nth(1).as_deref() == Some("expire-gates") {
        match engine.expire_gates().await {
            Ok(pairs) => {
                println!(
                    "{}",
                    serde_json::json!({
                        "expired": pairs.iter()
                            .map(|(w, n)| serde_json::json!({ "workflow_id": w, "node_id": n }))
                            .collect::<Vec<_>>()
                    })
                );
                return;
            }
            Err(e) => {
                eprintln!("expire-gates failed: {e}");
                std::process::exit(1);
            }
        }
    }

    match transport.as_str() {
        "http" => {
            let addr = SocketAddr::from(([127, 0, 0, 1], port));
            tracing::info!(%addr, "aether-mcp serving over HTTP");
            http::serve_http(engine, addr).await.expect("http server");
        }
        _ => {
            tracing::info!("aether-mcp serving over stdio");
            stdio::serve_stdio(engine).await.expect("stdio server");
        }
    }
}
