use crate::card_registry::CardRegistry;
use std::time::Duration;
use tokio::task::JoinHandle;

/// Periodically refreshes Agent Cards. A failed refresh preserves its last
/// valid snapshot and contributes to the registry's eligibility threshold.
pub struct HealthPoller {
    registry: CardRegistry,
    interval: Duration,
}

impl HealthPoller {
    pub fn new(registry: CardRegistry, interval: Duration) -> Self {
        Self { registry, interval }
    }

    pub fn start(self) -> JoinHandle<()> {
        tokio::spawn(async move { self.run().await })
    }

    pub async fn run_once(&self) {
        let registrations = match self.registry.list().await {
            Ok(registrations) => registrations,
            Err(error) => {
                tracing::error!(%error, "could not list Agent Cards for refresh");
                return;
            }
        };
        for registration in registrations {
            if let Err(error) = self.registry.refresh(&registration.registration_id).await {
                tracing::warn!(registration_id = %registration.registration_id, %error, "Agent Card refresh failed");
            }
        }
    }

    async fn run(self) {
        loop {
            tokio::time::sleep(self.interval).await;
            self.run_once().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::card_registry::{CardRegistry, RegistryPolicy, RegistryStore};
    use axum::{routing::get, Json, Router};
    use serde_json::json;
    use std::sync::{Arc, RwLock};
    use tokio::net::TcpListener;

    async fn spawn_card(body: Arc<RwLock<serde_json::Value>>) -> String {
        async fn handler(
            axum::extract::State(body): axum::extract::State<Arc<RwLock<serde_json::Value>>>,
        ) -> Json<serde_json::Value> {
            Json(body.read().unwrap().clone())
        }
        let app = Router::new().route("/card", get(handler)).with_state(body);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}/card")
    }

    async fn registry(card_url: &str, endpoint_url: &str) -> CardRegistry {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_owned();
        std::mem::forget(file);
        let origin = |value: &str| {
            reqwest::Url::parse(value)
                .unwrap()
                .origin()
                .ascii_serialization()
        };
        let allowed_origins = [origin(card_url), origin(endpoint_url)]
            .into_iter()
            .collect();
        CardRegistry::new(
            RegistryStore::open(path.to_str().unwrap()).unwrap(),
            RegistryPolicy {
                allow_loopback_http: true,
                allowed_origins,
                failure_threshold: 3,
                ..RegistryPolicy::default()
            },
        )
    }

    fn valid_card(endpoint: &str) -> serde_json::Value {
        json!({
            "name": "poll-test",
            "supportedInterfaces": [{
                "url": endpoint,
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0"
            }],
            "skills": [{"id": "run"}]
        })
    }

    #[tokio::test]
    async fn periodic_refresh_success_restores_eligibility() {
        let body = Arc::new(RwLock::new(valid_card("http://127.0.0.1:19101/a2a")));
        let url = spawn_card(body.clone()).await;
        let registry = registry(&url, "http://127.0.0.1:19101/a2a").await;
        let registered = registry.register_or_refresh(&url).await.unwrap();
        registry
            .record_transport_failure(&registered.registration_id, "temporary")
            .await
            .unwrap();
        registry
            .record_transport_failure(&registered.registration_id, "temporary")
            .await
            .unwrap();
        registry
            .record_transport_failure(&registered.registration_id, "temporary")
            .await
            .unwrap();
        assert!(
            !registry
                .inspect(&registered.registration_id)
                .await
                .unwrap()
                .unwrap()
                .eligible
        );

        let poller = HealthPoller::new(registry.clone(), Duration::from_secs(1));
        poller.run_once().await;
        assert!(
            registry
                .inspect(&registered.registration_id)
                .await
                .unwrap()
                .unwrap()
                .eligible
        );
    }

    #[tokio::test]
    async fn periodic_refresh_failures_eventually_remove_registration_from_eligibility() {
        let body = Arc::new(RwLock::new(valid_card("http://127.0.0.1:19102/a2a")));
        let url = spawn_card(body.clone()).await;
        let registry = registry(&url, "http://127.0.0.1:19102/a2a").await;
        let registered = registry.register_or_refresh(&url).await.unwrap();
        *body.write().unwrap() = json!({"name":"invalid", "supportedInterfaces":[]});
        let poller = HealthPoller::new(registry.clone(), Duration::from_secs(1));
        for _ in 0..3 {
            poller.run_once().await;
        }
        let after = registry
            .inspect(&registered.registration_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!after.eligible);
        assert_eq!(after.name, "poll-test");
        assert!(after.last_refresh_error.is_some());
    }
}
