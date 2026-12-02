use aether_core::acp_adapter::registration::Adapter;
use aether_core::card_registry::{CardRegistry, DestinationConfig, RegistryPolicy, RegistryStore};
use aether_core::health_poller::HealthPoller;
use aether_core::registry_server::{make_registry_router, make_registry_router_with_adapter};
use std::collections::HashSet;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let db_path = std::env::var("AETHER_DB_PATH").unwrap_or_else(|_| "aether.db".to_string());
    let port: u16 = std::env::var("AETHER_PORT")
        .unwrap_or_else(|_| "7070".to_string())
        .parse()
        .unwrap_or(7070);
    let poll_interval_secs: u64 = std::env::var("AETHER_POLL_INTERVAL_SECS")
        .unwrap_or_else(|_| "30".to_string())
        .parse()
        .unwrap_or(30);

    let store = RegistryStore::open(&db_path).unwrap_or_else(|e| {
        eprintln!("Failed to open registry store at {}: {}", db_path, e);
        std::process::exit(1);
    });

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
        .unwrap_or_else(|e| {
            eprintln!("Invalid AETHER_DESTINATION_CONFIG_JSON: {e}");
            std::process::exit(2);
        })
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

    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port))
        .await
        .unwrap_or_else(|e| {
            eprintln!("Failed to bind port {}: {}", port, e);
            std::process::exit(1);
        });

    let app = match Adapter::from_env(registry.clone()).unwrap_or_else(|error| {
        eprintln!("Failed to configure ACP adapter: {error}");
        std::process::exit(2);
    }) {
        Some(adapter) => {
            adapter.recover_owner().await.unwrap_or_else(|error| {
                eprintln!("Failed to fence prior ACP owner: {error}");
                std::process::exit(2);
            });
            make_registry_router_with_adapter(registry.clone(), adapter)
        }
        None => make_registry_router(registry.clone(), poll_interval_secs),
    };
    HealthPoller::new(registry, Duration::from_secs(poll_interval_secs)).start();
    eprintln!("Aether registry listening on port {}", port);
    axum::serve(listener, app).await.unwrap();
}
