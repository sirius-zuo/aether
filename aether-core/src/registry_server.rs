use crate::card_registry::CardRegistry;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisterRequest {
    pub card_url: String,
}

pub fn make_registry_router(registry: CardRegistry, _poll_interval_secs: u64) -> Router {
    Router::new()
        .route("/registry/agents", post(register_agent).get(list_agents))
        .route(
            "/registry/agents/:registration_id",
            get(inspect_agent).delete(deregister_agent),
        )
        .route(
            "/registry/agents/:registration_id/refresh",
            post(refresh_agent),
        )
        .with_state(registry)
}

pub fn make_registry_router_with_adapter(
    registry: CardRegistry,
    adapter: crate::acp_adapter::registration::Adapter,
) -> Router {
    make_registry_router(registry, 0)
        .merge(crate::acp_adapter::rpc::routes(adapter.clone()))
        .layer(axum::Extension(adapter))
}

async fn register_agent(
    State(registry): State<CardRegistry>,
    headers: HeaderMap,
    Json(request): Json<RegisterRequest>,
) -> Response {
    if !authorized(&registry, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match registry.register_or_refresh(&request.card_url).await {
        Ok(registration) => (StatusCode::OK, Json(registration)).into_response(),
        Err(error) => registry_error(error),
    }
}

async fn list_agents(State(registry): State<CardRegistry>, headers: HeaderMap) -> Response {
    if !authorized(&registry, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match registry.list().await {
        Ok(registrations) => (StatusCode::OK, Json(registrations)).into_response(),
        Err(error) => registry_error(error),
    }
}

async fn inspect_agent(
    State(registry): State<CardRegistry>,
    headers: HeaderMap,
    Path(registration_id): Path<String>,
) -> Response {
    if !authorized(&registry, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match registry.inspect(&registration_id).await {
        Ok(Some(registration)) => (StatusCode::OK, Json(registration)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => registry_error(error),
    }
}

async fn refresh_agent(
    State(registry): State<CardRegistry>,
    headers: HeaderMap,
    Path(registration_id): Path<String>,
) -> Response {
    if !authorized(&registry, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match registry.refresh(&registration_id).await {
        Ok(registration) => (StatusCode::OK, Json(registration)).into_response(),
        Err(error) => registry_error(error),
    }
}

async fn deregister_agent(
    State(registry): State<CardRegistry>,
    adapter: Option<axum::Extension<crate::acp_adapter::registration::Adapter>>,
    headers: HeaderMap,
    Path(registration_id): Path<String>,
) -> Response {
    if !authorized(&registry, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match registry.deregister(&registration_id).await {
        Ok(true) => {
            if let Some(axum::Extension(adapter)) = adapter {
                if let Err(error) = adapter.close_retired_registration(&registration_id).await {
                    tracing::error!(%error, "could not close retired attachment");
                }
            }
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => registry_error(error),
    }
}

fn authorized(registry: &CardRegistry, headers: &HeaderMap) -> bool {
    registry
        .policy()
        .management_token
        .as_ref()
        .is_none_or(|token| {
            let expected = format!("Bearer {token}");
            headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value == expected)
        })
}

fn registry_error(error: impl std::fmt::Display) -> Response {
    (
        StatusCode::BAD_GATEWAY,
        Json(serde_json::json!({ "error": error.to_string() })),
    )
        .into_response()
}
