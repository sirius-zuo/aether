use crate::state::AppState;
use aether_core::execution_store::{AttemptScope, ExecutionRecord};
use aether_core::resume::{GateDecisionInput, GateKey};
use aether_core::DagSpec;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::time::Duration;
use tokio_stream::wrappers::BroadcastStream;

#[derive(Clone)]
pub struct DashboardConfig {
    pub port: u16,
    pub auth_token: Option<String>,
}

impl Default for DashboardConfig {
    fn default() -> Self {
        Self {
            port: 7071,
            auth_token: None,
        }
    }
}

pub async fn start(
    state: std::sync::Arc<AppState>,
    config: DashboardConfig,
) -> std::io::Result<std::net::SocketAddr> {
    // The A2A runtime has no broadcast source. Publish snapshot changes observed
    // in its durable execution store so existing SSE clients still get updates.
    let poll_state = state.clone();
    tokio::spawn(async move {
        let mut previous = String::new();
        loop {
            if let Ok(workflows) = workflow_list(&poll_state).await {
                let serialized = workflows.to_string();
                if serialized != previous {
                    previous = serialized.clone();
                    let _ = poll_state.updates.send(serialized);
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    let auth = config.auth_token.clone();
    let app = Router::new()
        .route("/", get(index_handler))
        .route("/events", get(events_handler))
        .route("/api/workflows", get(workflows_handler))
        .route("/api/workflows/:id", get(workflow_handler))
        .route("/api/workflows/:id/graph", get(workflow_graph_handler))
        .route("/api/workflows/:id/requests", get(pending_requests_handler))
        .route("/api/workflows/:id/resume", post(resume_handler))
        .with_state(state)
        .layer(middleware::from_fn(move |req, next| {
            check_auth(req, next, auth.clone())
        }));
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{}", config.port)).await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(addr)
}

async fn check_auth(
    req: axum::extract::Request,
    next: Next,
    auth_token: Option<String>,
) -> Response {
    if let Some(required) = auth_token {
        let token = req
            .headers()
            .get("Authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        if token != Some(required.as_str()) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }
    next.run(req).await
}

async fn index_handler() -> Html<&'static str> {
    Html(include_str!("assets/index.html"))
}

async fn events_handler(
    State(state): State<std::sync::Arc<AppState>>,
) -> Sse<impl tokio_stream::Stream<Item = Result<Event, Infallible>>> {
    let stream = BroadcastStream::new(state.updates.subscribe()).filter_map(|event| async move {
        event
            .ok()
            .map(|data| Ok(Event::default().event("workflows").data(data)))
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn workflow_info(record: &ExecutionRecord) -> Value {
    let entries = serde_json::from_str::<DagSpec>(&record.workflow_spec)
        .map(|dag| {
            dag.entry_ids()
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    json!({ "workflow_id": record.workflow_id, "entries": entries, "updated_at": record.updated_at,
        "status": record.status.as_str(), "result": record.result.as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok()), "error": record.error })
}

fn node_info(node: aether_core::execution_store::ExecutionNodeRecord) -> Value {
    json!({
        "node_id": node.node_id, "status": node.status.as_str(), "output": node.output
            .as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok()),
        "kind": node.kind, "prompt": node.prompt, "approval_id": node.approval_id,
        "session_id": node.session_id, "gate_deadline": node.gate_deadline,
        "updated_at": node.updated_at,
    })
}

async fn workflow_list(state: &AppState) -> Result<Value, aether_core::AetherError> {
    let records = state
        .orchestrator
        .execution_store()
        .list_executions()
        .await?;
    let store = state.orchestrator.execution_store();
    let mut workflows = Vec::with_capacity(records.len());
    for record in records {
        let mut workflow = workflow_info(&record);
        if let Some((_, nodes)) = store.load_execution(&record.workflow_id).await? {
            workflow["nodes"] = Value::Array(nodes.into_iter().map(node_info).collect());
        }
        workflows.push(workflow);
    }
    Ok(Value::Array(workflows))
}

async fn workflows_handler(State(state): State<std::sync::Arc<AppState>>) -> Response {
    match workflow_list(&state).await {
        Ok(data) => Json(data).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn workflow_handler(
    Path(id): Path<String>,
    State(state): State<std::sync::Arc<AppState>>,
) -> Response {
    let Ok(workflow_id) = uuid::Uuid::parse_str(&id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match state
        .orchestrator
        .execution_store()
        .load_execution(&workflow_id.to_string())
        .await
    {
        Ok(Some((record, nodes))) => {
            let mut value = workflow_info(&record);
            value["nodes"] = Value::Array(nodes.into_iter().map(node_info).collect());
            Json(value).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn workflow_graph_handler(
    Path(id): Path<String>,
    State(state): State<std::sync::Arc<AppState>>,
) -> Response {
    let Ok(workflow_id) = uuid::Uuid::parse_str(&id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let loaded = state
        .orchestrator
        .execution_store()
        .load_execution(&workflow_id.to_string())
        .await;
    let Ok(Some((record, _))) = loaded else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Ok(dag) = serde_json::from_str::<DagSpec>(&record.workflow_spec) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut graph = String::from("graph TD\n");
    for node in &dag.nodes {
        let label: String = node
            .id
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | ' ') {
                    character
                } else {
                    '_'
                }
            })
            .collect();
        graph.push_str(&format!("  {}[\"{}\"]\n", mermaid_id(&node.id), label));
        for parent in &node.depends_on {
            graph.push_str(&format!(
                "  {} --> {}\n",
                mermaid_id(parent),
                mermaid_id(&node.id)
            ));
        }
    }
    graph.into_response()
}

fn mermaid_id(value: &str) -> String {
    let mut safe = String::from("n");
    for c in value.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            safe.push(c);
        } else {
            safe.push('_');
        }
    }
    safe
}

async fn pending_requests_handler(
    Path(id): Path<String>,
    State(state): State<std::sync::Arc<AppState>>,
) -> Response {
    let Ok(workflow_id) = uuid::Uuid::parse_str(&id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match state.orchestrator.pending_requests(workflow_id).await {
        Ok(requests) => {
            let store = state.orchestrator.execution_store();
            let mut output = Vec::with_capacity(requests.len());
            for request in requests {
                let node_id = store
                    .load_attempt(&request.request.key.attempt_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|attempt| match attempt.owner.scope {
                        AttemptScope::Node { node_id } => Some(node_id),
                        AttemptScope::Planning => None,
                    });
                output.push(json!({ "request": request.request, "state": request.state, "node_id": node_id }));
            }
            Json(Value::Array(output)).into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(Deserialize)]
struct ResumeBody {
    node_id: String,
    gate_key: GateKey,
    input: GateDecisionInput,
}

async fn resume_handler(
    Path(id): Path<String>,
    State(state): State<std::sync::Arc<AppState>>,
    body: Result<Json<ResumeBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(workflow_id) = uuid::Uuid::parse_str(&id) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(Json(body)) = body else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let store = state.orchestrator.execution_store();
    let attempt = store.load_attempt(&body.gate_key.attempt_id).await;
    let same_scope = match attempt {
        Ok(Some(attempt)) => {
            attempt.owner.workflow_id == workflow_id.to_string()
                && matches!(attempt.owner.scope, AttemptScope::Node { ref node_id } if node_id == &body.node_id)
        }
        _ => false,
    };
    let is_open_gate = state
        .orchestrator
        .pending_requests(workflow_id)
        .await
        .is_ok_and(|requests| {
            requests
                .iter()
                .any(|request| request.request.key == body.gate_key)
        });
    if !same_scope || !is_open_gate {
        return StatusCode::CONFLICT.into_response();
    }
    let outcome = state
        .orchestrator
        .resume_execution(workflow_id, &body.node_id, body.gate_key, body.input)
        .await;
    let status = match &outcome {
        aether_core::Outcome::Failed { error, .. }
            if error.contains("stale")
                || error.contains("expired")
                || error.contains("already decided") =>
        {
            StatusCode::CONFLICT
        }
        aether_core::Outcome::Failed { error, .. }
            if error.contains("option") || error.contains("text decision") =>
        {
            StatusCode::UNPROCESSABLE_ENTITY
        }
        _ => StatusCode::OK,
    };
    (status, Json(json!({"outcome": outcome}))).into_response()
}
