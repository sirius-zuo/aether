use aether_core::card_registry::{CardRegistry, DestinationConfig, RegistryPolicy, RegistryStore};
use aether_core::health_poller::HealthPoller;
use aether_core::registry_server::make_registry_router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::{Arc, RwLock};
use tokio::net::TcpListener;
use tower::ServiceExt;

#[derive(Clone)]
struct CardState(Arc<RwLock<Value>>);

async fn card(State(state): State<CardState>) -> Json<Value> {
    Json(state.0.read().unwrap().clone())
}

async fn spawn_card(card: Value) -> (String, Arc<RwLock<Value>>) {
    let card = Arc::new(RwLock::new(card));
    let app = Router::new()
        .route("/.well-known/agent-card.json", get(self::card))
        .with_state(CardState(card.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (
        format!("http://{address}/.well-known/agent-card.json"),
        card,
    )
}

async fn spawn_redirect(target: String) -> String {
    let app = Router::new().route(
        "/redirect",
        get(move || {
            let target = target.clone();
            async move {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(axum::http::header::LOCATION, target)],
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}/redirect")
}

fn card_value(name: &str, endpoint: &str, skills: &[&str]) -> Value {
    json!({
        "name": name,
        "supportedInterfaces": [{
            "url": endpoint,
            "protocolBinding": "JSONRPC",
            "protocolVersion": "1.0"
        }],
        "skills": skills.iter().map(|id| json!({"id": id, "name": id})).collect::<Vec<_>>()
    })
}

fn local_policy(_card_url: &str, endpoint_url: &str) -> RegistryPolicy {
    let origin = |value: &str| {
        reqwest::Url::parse(value)
            .unwrap()
            .origin()
            .ascii_serialization()
    };
    let mut allowed_origins = HashSet::new();
    allowed_origins.insert(origin(_card_url));
    allowed_origins.insert(origin(endpoint_url));
    RegistryPolicy {
        allowed_origins,
        allow_loopback_http: true,
        destinations: vec![DestinationConfig {
            interface_url: endpoint_url.to_owned(),
            credential_ref: Some("worker-token".to_owned()),
            replay_same_message_id: true,
        }],
        ..RegistryPolicy::default()
    }
}

async fn temp_store() -> RegistryStore {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_owned();
    std::mem::forget(file);
    RegistryStore::open(path.to_str().unwrap()).unwrap()
}

async fn response_json(response: axum::http::Response<Body>) -> Value {
    serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn operator_and_programmatic_concurrent_registration_of_same_card_is_idempotent() {
    let endpoint = "http://127.0.0.1:19001/a2a";
    let (card_url, _) = spawn_card(card_value("worker", endpoint, &["lookup"])).await;
    let store = temp_store().await;
    let registry = CardRegistry::new(store.clone(), local_policy(&card_url, endpoint));
    let app = make_registry_router(registry.clone(), 30);
    let request = Request::post("/registry/agents")
        .header("content-type", "application/json")
        .body(Body::from(json!({"card_url": card_url}).to_string()))
        .unwrap();

    let (programmatic, operator) = tokio::join!(
        registry.register_or_refresh(&card_url),
        app.clone().oneshot(request),
    );
    let programmatic = programmatic.unwrap();
    let operator = operator.unwrap();
    assert_eq!(operator.status(), StatusCode::OK);
    let operator: Value = response_json(operator).await;
    assert_eq!(operator["registration_id"], programmatic.registration_id);
    assert_eq!(operator["skill_ids"], json!(["lookup"]));
    let listed = registry.list().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].registration_id, programmatic.registration_id);

    let requests = (0..12).map(|_| {
        let registry = registry.clone();
        let card_url = card_url.clone();
        async move { registry.register_or_refresh(&card_url).await.unwrap() }
    });
    let registrations = futures::future::join_all(requests).await;
    assert!(registrations
        .iter()
        .all(|item| item.registration_id == programmatic.registration_id));
    assert_eq!(registry.list().await.unwrap().len(), 1);
}

#[tokio::test]
async fn refresh_atomically_replaces_snapshot_and_bad_fetch_preserves_last_valid_card() {
    let endpoint1 = "http://127.0.0.1:19002/a2a";
    let endpoint2 = "http://127.0.0.1:19003/a2a";
    let (card_url, body) = spawn_card(card_value("worker", endpoint1, &["lookup"])).await;
    let mut policy = local_policy(&card_url, endpoint1);
    policy.allowed_origins.insert(
        reqwest::Url::parse(endpoint2)
            .unwrap()
            .origin()
            .ascii_serialization(),
    );
    policy.destinations.push(DestinationConfig {
        interface_url: endpoint2.to_owned(),
        credential_ref: Some("worker-token-v2".to_owned()),
        replay_same_message_id: false,
    });
    let registry = CardRegistry::new(temp_store().await, policy);
    let initial = registry.register_or_refresh(&card_url).await.unwrap();
    assert_eq!(initial.interface.url, endpoint1);

    *body.write().unwrap() = card_value("worker-v2", endpoint2, &["lookup", "summarize"]);
    let updated = registry.refresh(&initial.registration_id).await.unwrap();
    assert_eq!(updated.registration_id, initial.registration_id);
    assert_eq!(updated.name, "worker-v2");
    assert_eq!(updated.interface.url, endpoint2);
    assert_eq!(updated.skill_ids, vec!["lookup", "summarize"]);
    assert_eq!(updated.credential_ref.as_deref(), Some("worker-token-v2"));
    assert!(!updated.replay_same_message_id);

    *body.write().unwrap() = json!({"name": "invalid card", "supportedInterfaces": []});
    assert!(registry.refresh(&initial.registration_id).await.is_err());
    let after_failure = registry
        .inspect(&initial.registration_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_failure.name, "worker-v2");
    assert_eq!(after_failure.interface.url, endpoint2);
    assert!(after_failure.last_refresh_error.is_some());
}

#[tokio::test]
async fn resolution_uses_stable_replica_order_exact_skill_and_pinned_name_priority() {
    let endpoint_a = "http://127.0.0.1:19004/a2a";
    let endpoint_b = "http://127.0.0.1:19005/a2a";
    let (url_a, _) = spawn_card(card_value("alpha", endpoint_a, &["skill", "skill-extra"])).await;
    let (url_b, _) = spawn_card(card_value("beta", endpoint_b, &["skill"])).await;
    let store = temp_store().await;
    let a = CardRegistry::new(store.clone(), local_policy(&url_a, endpoint_a));
    let b = CardRegistry::new(store, local_policy(&url_b, endpoint_b));
    a.register_or_refresh(&url_a).await.unwrap();
    b.register_or_refresh(&url_b).await.unwrap();

    let first = a.resolve(None, Some("skill")).await.unwrap();
    assert_eq!(first.name, "alpha");
    assert_eq!(first.interface.url, endpoint_a);
    let next = a.resolve(None, Some("skill")).await.unwrap();
    assert_eq!(next.registration_id, first.registration_id);
    assert!(a.resolve(None, Some("ski")).await.is_err());

    let pinned = a.resolve(Some("beta"), Some("skill-extra")).await.unwrap();
    assert_eq!(pinned.name, "beta");
    assert_eq!(pinned.interface.url, endpoint_b);
    assert_eq!(pinned.credential_ref.as_deref(), Some("worker-token"));
    assert!(pinned.replay_same_message_id);
}

#[tokio::test]
async fn deregistration_only_changes_future_resolutions() {
    let endpoint = "http://127.0.0.1:19006/a2a";
    let (card_url, _) = spawn_card(card_value("worker", endpoint, &["skill"])).await;
    let registry = CardRegistry::new(temp_store().await, local_policy(&card_url, endpoint));
    let registration = registry.register_or_refresh(&card_url).await.unwrap();
    let saved = registry.resolve(None, Some("skill")).await.unwrap();
    assert!(registry
        .deregister(&registration.registration_id)
        .await
        .unwrap());
    assert!(registry.resolve(None, Some("skill")).await.is_err());
    assert_eq!(saved.registration_id, registration.registration_id);
    assert_eq!(saved.interface.url, endpoint);
}

#[tokio::test]
async fn periodic_card_refresh_and_transport_failures_feed_eligibility() {
    let endpoint = "http://127.0.0.1:19008/a2a";
    let (card_url, body) = spawn_card(card_value("worker", endpoint, &["skill"])).await;
    let registry = CardRegistry::new(
        temp_store().await,
        RegistryPolicy {
            failure_threshold: 3,
            ..local_policy(&card_url, endpoint)
        },
    );
    let registered = registry.register_or_refresh(&card_url).await.unwrap();
    for _ in 0..3 {
        registry
            .record_transport_failure(&registered.registration_id, "transport unavailable")
            .await
            .unwrap();
    }
    assert!(
        !registry
            .inspect(&registered.registration_id)
            .await
            .unwrap()
            .unwrap()
            .eligible
    );

    let poller = HealthPoller::new(registry.clone(), std::time::Duration::from_secs(1));
    poller.run_once().await;
    assert!(
        registry
            .inspect(&registered.registration_id)
            .await
            .unwrap()
            .unwrap()
            .eligible
    );

    *body.write().unwrap() = json!({"name":"invalid", "supportedInterfaces":[]});
    for _ in 0..3 {
        poller.run_once().await;
    }
    let after_failure = registry
        .inspect(&registered.registration_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!after_failure.eligible);
    assert_eq!(after_failure.name, "worker");
    assert!(after_failure.last_refresh_error.is_some());
}

#[tokio::test]
async fn interface_origin_must_be_approved_and_card_redirects_are_not_followed() {
    let endpoint = "http://127.0.0.1:19009/a2a";
    let (card_url, _) = spawn_card(card_value("worker", endpoint, &["skill"])).await;
    let strict_policy = RegistryPolicy {
        allow_loopback_http: true,
        ..RegistryPolicy::default()
    };
    let strict = CardRegistry::new(temp_store().await, strict_policy);
    assert!(strict.register_or_refresh(&card_url).await.is_err());
    assert!(strict.list().await.unwrap().is_empty());

    let redirect_url = spawn_redirect(card_url.clone()).await;
    let redirect_policy = RegistryPolicy {
        allow_loopback_http: true,
        allowed_origins: [reqwest::Url::parse(&redirect_url)
            .unwrap()
            .origin()
            .ascii_serialization()]
        .into_iter()
        .collect(),
        ..RegistryPolicy::default()
    };
    let redirect_registry = CardRegistry::new(temp_store().await, redirect_policy);
    assert!(redirect_registry
        .register_or_refresh(&redirect_url)
        .await
        .is_err());
    assert!(redirect_registry.list().await.unwrap().is_empty());
}

#[tokio::test]
async fn management_http_lists_inspects_refreshes_and_deregisters_cards_with_auth() {
    let endpoint = "http://127.0.0.1:19010/a2a";
    let (card_url, _) = spawn_card(card_value("worker", endpoint, &["skill"])).await;
    let mut policy = local_policy(&card_url, endpoint);
    policy.management_token = Some("operator-secret".into());
    let registry = CardRegistry::new(temp_store().await, policy);
    let app = make_registry_router(registry, 30);

    let unauthorized = app
        .clone()
        .oneshot(
            Request::post("/registry/agents")
                .header("content-type", "application/json")
                .body(Body::from(json!({"card_url": card_url}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let registered = app
        .clone()
        .oneshot(
            Request::post("/registry/agents")
                .header("authorization", "Bearer operator-secret")
                .header("content-type", "application/json")
                .body(Body::from(json!({"card_url": card_url}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(registered.status(), StatusCode::OK);
    let registered = response_json(registered).await;
    let id = registered["registration_id"].as_str().unwrap();

    let listed = app
        .clone()
        .oneshot(
            Request::get("/registry/agents")
                .header("authorization", "Bearer operator-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    assert_eq!(response_json(listed).await.as_array().unwrap().len(), 1);

    let inspected = app
        .clone()
        .oneshot(
            Request::get(format!("/registry/agents/{id}"))
                .header("authorization", "Bearer operator-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(inspected.status(), StatusCode::OK);
    assert_eq!(response_json(inspected).await["registration_id"], id);

    let refreshed = app
        .clone()
        .oneshot(
            Request::post(format!("/registry/agents/{id}/refresh"))
                .header("authorization", "Bearer operator-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(refreshed.status(), StatusCode::OK);
    assert_eq!(response_json(refreshed).await["registration_id"], id);

    let deleted = app
        .clone()
        .oneshot(
            Request::delete(format!("/registry/agents/{id}"))
                .header("authorization", "Bearer operator-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let missing = app
        .oneshot(
            Request::get(format!("/registry/agents/{id}"))
                .header("authorization", "Bearer operator-secret")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn fresh_schema_reopens_and_legacy_schema_is_rejected_without_mutation() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_owned();
    let endpoint = "http://127.0.0.1:19007/a2a";
    let (card_url, _) = spawn_card(card_value("worker", endpoint, &["skill"])).await;
    let registry = CardRegistry::new(
        RegistryStore::open(path.to_str().unwrap()).unwrap(),
        local_policy(&card_url, endpoint),
    );
    let entry = registry.register_or_refresh(&card_url).await.unwrap();
    drop(registry);
    let reopened = RegistryStore::open(path.to_str().unwrap()).unwrap();
    assert_eq!(
        reopened
            .inspect(&entry.registration_id)
            .await
            .unwrap()
            .unwrap()
            .name,
        "worker"
    );

    let old = tempfile::NamedTempFile::new().unwrap();
    let legacy = rusqlite::Connection::open(old.path()).unwrap();
    legacy.execute_batch(
        "CREATE TABLE agents(instance_id TEXT PRIMARY KEY, name TEXT NOT NULL, http_url TEXT NOT NULL UNIQUE, capabilities TEXT NOT NULL, metadata TEXT NOT NULL, registered_at TEXT NOT NULL, last_health_check TEXT, status TEXT NOT NULL);
         INSERT INTO agents VALUES ('old','legacy','http://legacy','[]','{}','now',NULL,'healthy');
         CREATE TABLE events(id INTEGER PRIMARY KEY, instance_id TEXT, event_type TEXT, payload TEXT, received_at TEXT);",
    ).unwrap();
    drop(legacy);
    assert!(RegistryStore::open(old.path().to_str().unwrap()).is_err());
    let legacy = rusqlite::Connection::open(old.path()).unwrap();
    let count: i64 = legacy
        .query_row("SELECT count(*) FROM agents", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
}
