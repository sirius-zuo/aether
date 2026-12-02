use super::{
    approval::{Answer, Questions},
    attachment::{AcpError, PermissionDelivery, TurnEvent},
    registration::{Adapter, LiveBinding, RegisterInstance},
    store::{is_terminal, Acceptance, Binding, PermissionState, StoredTask, TaskFilter},
    turn::{prompt_parts, PromptPart, TurnOutput},
};
use crate::{AetherError, Message, Part, SendMessageRequest, Task, TaskState, TaskStatus};
use axum::{
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

pub(super) type Control = mpsc::Sender<TurnCommand>;

pub(super) enum TurnCommand {
    Cancel(Option<oneshot::Sender<()>>),
    Answer {
        message: Box<Message>,
        answer: Answer,
        reply: oneshot::Sender<Result<Acceptance, RpcError>>,
    },
}

pub(crate) fn routes(adapter: Adapter) -> Router {
    Router::new()
        .route("/registry/acp-instances", post(register))
        .route(
            "/registry/acp-instances/clear-workspace-hold",
            post(clear_hold),
        )
        .route("/adapted/:binding/agent-card.json", get(card))
        .route("/adapted/:binding/a2a", post(rpc))
        .with_state(adapter)
}

async fn register(
    State(adapter): State<Adapter>,
    headers: HeaderMap,
    Json(request): Json<RegisterInstance>,
) -> Response {
    if !adapter.manage(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match tokio::spawn(async move { adapter.register(request).await }).await {
        Ok(Ok(registration)) => (StatusCode::OK, Json(registration)).into_response(),
        Ok(Err(error)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":error.to_string()})),
        )
            .into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(Deserialize)]
struct ClearHold {
    workspace_ref: String,
}

async fn clear_hold(
    State(adapter): State<Adapter>,
    headers: HeaderMap,
    Json(request): Json<ClearHold>,
) -> Response {
    if !adapter.manage(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    match adapter.clear_hold(&request.workspace_ref).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":error.to_string()})),
        )
            .into_response(),
    }
}

async fn card(State(adapter): State<Adapter>, Path(binding): Path<String>) -> Response {
    match adapter.card(&binding).await {
        Ok(Some(card)) => Json(card).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

#[derive(Deserialize)]
struct RpcRequest {
    jsonrpc: String,
    id: Value,
    method: String,
    #[serde(default)]
    params: Value,
}

pub(super) struct RpcError {
    code: i32,
    message: String,
}

impl RpcError {
    fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(-32602, message)
    }

    fn not_found() -> Self {
        Self::new(-32001, "Task not found")
    }

    fn internal(error: AetherError) -> Self {
        tracing::error!(%error, "adapter task persistence failed");
        Self::new(-32603, "adapter task persistence failed")
    }
}

#[derive(Deserialize)]
struct SendParams {
    message: Message,
    #[serde(default)]
    configuration: SendConfig,
    tenant: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SendConfig {
    #[serde(default)]
    return_immediately: bool,
    history_length: Option<usize>,
    accepted_output_modes: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TaskParams {
    id: String,
    history_length: Option<usize>,
    tenant: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListParams {
    context_id: Option<String>,
    status: Option<TaskState>,
    page_size: Option<u32>,
    page_token: Option<String>,
    history_length: Option<usize>,
    status_timestamp_after: Option<String>,
    #[serde(default)]
    include_artifacts: bool,
    tenant: Option<String>,
}

async fn rpc(
    State(adapter): State<Adapter>,
    Path(id): Path<String>,
    headers: HeaderMap,
    bytes: Bytes,
) -> Response {
    let binding = match adapter.store.binding(&id).await {
        Ok(Some(binding)) => binding,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(_) => return StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    };
    let Some(principal) = adapter.principal(&binding, &headers) else {
        return (StatusCode::UNAUTHORIZED, [("www-authenticate", "Bearer")]).into_response();
    };
    let json: Value = match serde_json::from_slice(&bytes) {
        Ok(json) => json,
        Err(_) => return response(Value::Null, Err(RpcError::new(-32700, "Parse error"))),
    };
    let call: RpcRequest = match serde_json::from_value(json) {
        Ok(call) if valid_call(&call) => call,
        _ => return response(Value::Null, Err(RpcError::new(-32600, "Invalid Request"))),
    };
    if headers.get("a2a-version").is_some_and(|v| v != "1.0") {
        return response(
            call.id,
            Err(RpcError::new(-32009, "unsupported A2A version")),
        );
    }
    let result = dispatch(&adapter, &binding, &principal, &call.method, call.params).await;
    response(call.id, result)
}

fn valid_call(call: &RpcRequest) -> bool {
    call.jsonrpc == "2.0" && (call.id.is_string() || call.id.is_number() || call.id.is_null())
}

fn response(id: Value, result: Result<Value, RpcError>) -> Response {
    Json(match result {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err(error) => {
            json!({"jsonrpc":"2.0","id":id,"error":{"code":error.code,"message":error.message}})
        }
    })
    .into_response()
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, RpcError> {
    serde_json::from_value(params).map_err(|err| RpcError::invalid(err.to_string()))
}

fn tenant(value: Option<&str>) -> Result<(), RpcError> {
    if value.is_some_and(|value| !value.is_empty()) {
        return Err(RpcError::invalid(
            "tenant is not supported by this endpoint",
        ));
    }
    Ok(())
}

async fn dispatch(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    method: &str,
    params: Value,
) -> Result<Value, RpcError> {
    match method {
        "SendMessage" => send(adapter, binding, principal, decode(params)?).await,
        "GetTask" => {
            let params: TaskParams = decode(params)?;
            tenant(params.tenant.as_deref())?;
            let stored = lookup(adapter, binding, principal, &params.id).await?;
            Ok(json!(with_history(stored.task, params.history_length)))
        }
        "ListTasks" => list(adapter, binding, principal, decode(params)?).await,
        "CancelTask" => {
            let params: TaskParams = decode(params)?;
            tenant(params.tenant.as_deref())?;
            let task = cancel(adapter, binding, principal, &params.id).await?;
            Ok(json!(task))
        }
        _ => Err(RpcError::new(-32601, "Method not found")),
    }
}

async fn send(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    params: SendParams,
) -> Result<Value, RpcError> {
    tenant(params.tenant.as_deref())?;
    if params
        .configuration
        .accepted_output_modes
        .as_ref()
        .is_some_and(|modes| !modes.is_empty() && !modes.iter().any(|mode| mode == "text/plain"))
    {
        return Err(RpcError::new(-32005, "task returns text/plain"));
    }
    if params.message.role != "ROLE_USER" {
        return Err(RpcError::invalid("expected a user message"));
    }
    if params.message.task_id.is_some() {
        return follow_up(adapter, binding, principal, params).await;
    }
    let parts = prompt_parts(&params.message.parts)
        .map_err(|error| RpcError::invalid(error.to_string()))?;
    let request = SendMessageRequest::new(params.message);
    // Hand off acceptance and worker creation together so a client disconnect
    // cannot orphan a durable receipt between those two steps.
    let owner = adapter.clone();
    let owner_binding = binding.clone();
    let caller = principal.to_owned();
    let accepted = tokio::spawn(async move {
        if let Some(receipt) = owner
            .store
            .receipt(&owner_binding.id, &caller, &request.message)
            .await
            .map_err(|error| RpcError::invalid(error.to_string()))?
        {
            return Ok(receipt);
        }
        if !owner.is_live(&owner_binding.id).await {
            return Err(RpcError::invalid("binding has no live ACP attachment"));
        }
        let accepted = owner
            .store
            .accept_message(&owner_binding.id, &caller, &request)
            .await
            .map_err(|error| RpcError::invalid(error.to_string()))?;
        if accepted.is_new {
            let (control, commands) = mpsc::channel(16);
            let id = accepted.task.task.id.clone();
            owner.controls.lock().await.insert(id.clone(), control);
            let stored = accepted.task.clone();
            tokio::spawn(async move {
                run_task(&owner, &owner_binding, &caller, stored, parts, commands).await;
                owner.controls.lock().await.remove(&id);
                if let Err(error) = owner.close_when_idle(&owner_binding.id).await {
                    tracing::error!(%error, "could not close retired ACP attachment");
                }
            });
        }
        Ok::<_, RpcError>(accepted)
    })
    .await
    .map_err(|_| RpcError::new(-32603, "task owner stopped"))??;
    let task = if params.configuration.return_immediately {
        accepted.task.task
    } else {
        wait(adapter, binding, principal, &accepted.task.task.id, None).await?
    };
    Ok(json!({"task":with_history(task, params.configuration.history_length)}))
}

async fn follow_up(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    params: SendParams,
) -> Result<Value, RpcError> {
    let message = params.message;
    let id = message.task_id.as_deref().unwrap_or_default().to_owned();
    let stored = lookup(adapter, binding, principal, &id).await?;
    if message.context_id.as_deref() != Some(stored.task.context_id.as_str()) {
        return Err(RpcError::invalid("task and context do not match"));
    }
    let answer = Answer::parse(&message).map_err(RpcError::invalid)?;
    let receipt = adapter
        .store
        .receipt(&binding.id, principal, &message)
        .await
        .map_err(|error| RpcError::invalid(error.to_string()))?;
    let accepted = if let Some(receipt) = receipt {
        receipt
    } else {
        let control = adapter.controls.lock().await.get(&id).cloned();
        let (reply, accepted) = oneshot::channel();
        let mut in_flight = false;
        if let Some(control) = control {
            in_flight = control
                .send(TurnCommand::Answer {
                    message: Box::new(message.clone()),
                    answer,
                    reply,
                })
                .await
                .is_ok();
        }
        match if in_flight { accepted.await.ok() } else { None } {
            Some(result) => result?,
            None => adapter
                .store
                .receipt(&binding.id, principal, &message)
                .await
                .map_err(|error| RpcError::invalid(error.to_string()))?
                .ok_or_else(|| RpcError::invalid("task has no live permission request"))?,
        }
    };
    let task = if params.configuration.return_immediately {
        accepted.task.task
    } else {
        wait(
            adapter,
            binding,
            principal,
            &id,
            Some(accepted.receipt_revision),
        )
        .await?
    };
    Ok(json!({"task":with_history(task, params.configuration.history_length)}))
}

async fn list(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    params: ListParams,
) -> Result<Value, RpcError> {
    tenant(params.tenant.as_deref())?;
    let limit = params.page_size.unwrap_or(50);
    if !(1..=100).contains(&limit) {
        return Err(RpcError::invalid("pageSize must be between 1 and 100"));
    }
    let after = params
        .page_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map(|token| {
            let (row, timestamp) = token
                .split_once(':')
                .ok_or_else(|| RpcError::invalid("invalid pageToken"))?;
            let row = row
                .parse::<i64>()
                .ok()
                .filter(|value| *value > 0)
                .ok_or_else(|| RpcError::invalid("invalid pageToken"))?;
            if chrono::DateTime::parse_from_rfc3339(timestamp).is_err() {
                return Err(RpcError::invalid("invalid pageToken"));
            }
            Ok((timestamp.to_owned(), row))
        })
        .transpose()?;
    if params
        .status_timestamp_after
        .as_deref()
        .is_some_and(|value| chrono::DateTime::parse_from_rfc3339(value).is_err())
    {
        return Err(RpcError::invalid("invalid statusTimestampAfter"));
    }
    let (tasks, cursor, total) = adapter
        .store
        .list_tasks(
            &binding.id,
            principal,
            TaskFilter {
                context: params.context_id,
                state: params
                    .status
                    .map(|state| json!(state).as_str().unwrap_or_default().to_owned()),
                updated_after: params.status_timestamp_after,
                after,
                limit,
            },
        )
        .await
        .map_err(RpcError::internal)?;
    let tasks: Vec<_> = tasks
        .into_iter()
        .map(|task| {
            let mut task = json!(with_history(task, params.history_length));
            if !params.include_artifacts {
                if let Some(fields) = task.as_object_mut() {
                    fields.remove("artifacts");
                }
            }
            task
        })
        .collect();
    let next = cursor
        .map(|(timestamp, row)| format!("{row}:{timestamp}"))
        .unwrap_or_default();
    Ok(json!({"tasks":tasks,"nextPageToken":next,"totalSize":total,"pageSize":limit}))
}

fn with_history(mut task: Task, length: Option<usize>) -> Task {
    trim_history(&mut task, length);
    task
}

fn trim_history(task: &mut Task, length: Option<usize>) {
    if let Some(length) = length {
        let skip = task.history.len().saturating_sub(length);
        task.history.drain(..skip);
    }
}

async fn lookup(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    id: &str,
) -> Result<StoredTask, RpcError> {
    adapter
        .store
        .get_task(&binding.id, principal, id)
        .await
        .map_err(RpcError::internal)?
        .ok_or_else(RpcError::not_found)
}

async fn wait(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    id: &str,
    after: Option<i64>,
) -> Result<Task, RpcError> {
    let mut revisions = adapter.revision.subscribe();
    loop {
        let stored = lookup(adapter, binding, principal, id).await?;
        let state = stored.task.status.state;
        if is_terminal(state)
            || state == TaskState::AuthRequired
            || (state == TaskState::InputRequired
                && after.is_none_or(|revision| stored.revision > revision))
        {
            return Ok(stored.task);
        }
        revisions
            .changed()
            .await
            .map_err(|_| RpcError::new(-32603, "adapter stopped"))?;
    }
}

async fn cancel(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    id: &str,
) -> Result<Task, RpcError> {
    loop {
        let mut stored = lookup(adapter, binding, principal, id).await?;
        if is_terminal(stored.task.status.state)
            || stored.task.status.state == TaskState::AuthRequired
        {
            return Err(RpcError::new(-32002, "task is no longer cancelable"));
        }
        if !stored.dispatched {
            status(&mut stored.task, TaskState::Canceled, None);
            if adapter
                .store
                .transition_task(
                    &binding.id,
                    principal,
                    stored.revision,
                    stored.task.clone(),
                    stored.permissions,
                )
                .await
                .map_err(RpcError::internal)?
            {
                adapter.notify();
                return Ok(stored.task);
            }
            continue;
        }
        let control = adapter
            .controls
            .lock()
            .await
            .get(id)
            .cloned()
            .ok_or_else(|| RpcError::new(-32002, "task has no live turn"))?;
        let (reply, done) = oneshot::channel();
        control
            .send(TurnCommand::Cancel(Some(reply)))
            .await
            .map_err(|_| RpcError::new(-32002, "task has no live turn"))?;
        done.await
            .map_err(|_| RpcError::new(-32002, "task has no live turn"))?;
        // Wait for the confirmed outcome, even if the previous state contained
        // an input request.
        let mut wake = adapter.revision.subscribe();
        loop {
            let stored = lookup(adapter, binding, principal, id).await?;
            if is_terminal(stored.task.status.state)
                || stored.task.status.state == TaskState::AuthRequired
            {
                return Ok(stored.task);
            }
            wake.changed()
                .await
                .map_err(|_| RpcError::new(-32603, "adapter stopped"))?;
        }
    }
}

async fn run_task(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    stored: StoredTask,
    parts: Vec<PromptPart>,
    commands: mpsc::Receiver<TurnCommand>,
) {
    let id = stored.task.id.clone();
    let live = adapter.live.read().await.get(&binding.id).cloned();
    let result = match live {
        Some(live) => drive(adapter, binding, principal, &stored, parts, commands, live).await,
        None => Err(AcpError::Transport("binding has no live attachment".into())),
    };
    if let Err(error) = result {
        if matches!(error, AcpError::Transport(_)) || !adapter.is_live(&binding.id).await {
            if let Err(recovery) = adapter
                .lose_binding(&binding.id, binding.generation, &error.to_string())
                .await
            {
                tracing::error!(%recovery, "could not settle interrupted ACP turn");
            }
            return;
        }
        let Ok(current) = lookup(adapter, binding, principal, &id).await else {
            return;
        };
        let (state, diagnostic, _) = TurnOutput::default().finish(Err(error));
        let mut task = current.task;
        status(&mut task, state, diagnostic.map(Part::text));
        let _ = save(
            adapter,
            binding,
            principal,
            current.revision,
            task,
            current.permissions,
        )
        .await;
    }
}

async fn drive(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    stored: &StoredTask,
    parts: Vec<PromptPart>,
    mut commands: mpsc::Receiver<TurnCommand>,
    live: LiveBinding,
) -> Result<(), AcpError> {
    let mut task = stored.task.clone();
    let session = match &stored.session_id {
        Some(session) => session.clone(),
        None => {
            let session = live
                .attachment
                .new_session(&live.defaults)
                .await
                .map_err(|error| {
                    if error.is_auth_required() {
                        error
                    } else {
                        AcpError::Protocol(format!("could not establish ACP session: {error}"))
                    }
                })?;
            if !adapter
                .store
                .attach_session(&binding.id, principal, &task.id, stored.revision, &session)
                .await
                .map_err(persistence)?
            {
                return Ok(());
            }
            session
        }
    };
    if !adapter
        .store
        .claim_dispatch(&binding.id, principal, &task.id, stored.revision)
        .await
        .map_err(persistence)?
    {
        return Err(AcpError::Protocol(
            "dispatch was superseded or workspace is held".into(),
        ));
    }
    let mut revision = stored.revision + 1;
    status(&mut task, TaskState::Working, None);
    if !save(adapter, binding, principal, revision, task.clone(), vec![]).await? {
        return Ok(());
    }
    revision += 1;
    let mut turn = live.attachment.prompt(&session, parts.clone()).await?;
    let mut output = TurnOutput::default();
    let mut questions = Questions::default();
    let mut cancel_until = None;
    let mut can_restore = stored.session_id.is_some();
    loop {
        let result = tokio::select! {
            event = turn.next() => match event {
                Some(TurnEvent::Update(update)) => {
                    can_restore = false;
                    if let Some(progress) = output.update(update) {
                        if task.status.state != TaskState::InputRequired {
                            status(&mut task, TaskState::Working, Some(Part::data(progress)));
                        }
                    }
                    task.artifacts = output.artifacts(false);
                    if !save(adapter, binding, principal, revision, task.clone(), questions.records.clone()).await? { return Ok(()); }
                    revision += 1;
                    continue;
                }
                Some(TurnEvent::Permission(request)) => {
                    can_restore = false;
                    if cancel_until.is_some() {
                        request.callback.respond(&live.attachment, None).await?;
                        continue;
                    }
                    questions.queue(request)?;
                    questions.publish(&mut task, live.permission_timeout_secs);
                    if !save(adapter, binding, principal, revision, task.clone(), questions.records.clone()).await? { return Ok(()); }
                    revision += 1;
                    continue;
                }
                Some(TurnEvent::Finished(Err(AcpError::Remote { code: -32002, .. }))) if can_restore && cancel_until.is_none() => {
                    // The peer explicitly rejected an unknown session before any
                    // turn updates. Loading here cannot repeat an accepted turn.
                    can_restore = false;
                    live.attachment.load_session(&session, &live.defaults).await.map_err(|error|
                        AcpError::Protocol(format!("ACP session continuity could not be restored: {error}")))?;
                    turn = live.attachment.prompt(&session, parts.clone()).await?;
                    continue;
                }
                Some(TurnEvent::Finished(result)) => result,
                None => Err(AcpError::Transport("turn ended before its outcome was reported".into())),
            },
            Some(command) = next_command(&mut commands, questions.expiry()) => {
                match command {
                    TurnCommand::Cancel(reply) => {
                        if cancel_until.is_some() {
                            if let Some(reply) = reply { let _ = reply.send(()); }
                            continue;
                        }
                        questions.close_open();
                        status(&mut task, TaskState::Working, Some(Part::text("Stopping ACP turn")));
                        if !save(adapter, binding, principal, revision, task.clone(), questions.records.clone()).await? { return Ok(()); }
                        revision += 1;
                        let stopping = async {
                            questions.cancel_callbacks(&live.attachment).await?;
                            turn.cancel().await
                        }.await;
                        if let Some(reply) = reply { let _ = reply.send(()); }
                        if let Err(error) = stopping {
                            if matches!(error, AcpError::Transport(_)) {
                                return Err(error);
                            }
                            // The prompt can finish while the cancellation is being
                            // issued. Consume the peer's recorded stop reason.
                        }
                        cancel_until = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(15));
                    }
                    TurnCommand::Answer { message, answer, reply } => {
                        let duplicate = adapter.store.receipt(&binding.id, principal, &message).await;
                        match duplicate {
                            Ok(Some(receipt)) => { let _ = reply.send(Ok(receipt)); continue; }
                            Err(error) => { let _ = reply.send(Err(RpcError::invalid(error.to_string()))); continue; }
                            Ok(None) => {}
                        }
                        let index = match questions.selected(&answer) {
                            Ok(index) => index,
                            Err(error) => { let _ = reply.send(Err(RpcError::invalid(error))); continue; }
                        };
                        let mut claimed = questions.records.clone();
                        claimed[index].state = PermissionState::Claimed;
                        claimed[index].decision_message_id = Some(message.message_id.clone());
                        claimed[index].selected_option = Some(answer.option_id.clone());
                        let mut answering = task.clone();
                        answering.history.push((*message).clone());
                        status(&mut answering, TaskState::Working, None);
                        let accepted = adapter.store.commit_decision(&binding.id, principal, revision,
                            answering.clone(), claimed.clone(), *message).await;
                        match accepted {
                            Err(error) => {
                                let _ = reply.send(Err(RpcError::invalid(error.to_string())));
                                continue;
                            }
                            Ok(accepted) if !accepted.is_new => {
                                let _ = reply.send(Ok(accepted));
                                continue;
                            }
                            Ok(accepted) => {
                                let _ = reply.send(Ok(accepted));
                            }
                        }
                        task = answering;
                        questions.records = claimed;
                        revision += 1;
                        adapter.notify();
                        match questions.signal(&live.attachment, &answer.request_id, &answer.option_id).await? {
                            PermissionDelivery::Written => {
                                questions.records[index].state = PermissionState::Answered;
                                questions.publish(&mut task, live.permission_timeout_secs);
                            }
                            PermissionDelivery::TurnFinished => {
                                // The connection already queued the real terminal event.
                                // Keep the unsent decision for audit and consume that event.
                                questions.records[index].state = PermissionState::Closed;
                                questions.close_open();
                            }
                        }
                        if !save(adapter, binding, principal, revision, task.clone(), questions.records.clone()).await? { return Ok(()); }
                        revision += 1;
                    }
                }
                continue;
            },
            _ = async { if let Some(deadline) = cancel_until {
                tokio::time::sleep_until(deadline).await;
            } else { std::future::pending::<()>().await; } } => {
                live.attachment.close().await;
                Err(AcpError::Transport("cancellation timed out; workspace effects are uncertain".into()))
            },
        };
        if matches!(result, Err(AcpError::Transport(_))) || !live.attachment.is_live() {
            return result
                .map(|_| ())
                .and(Err(AcpError::Transport("ACP attachment lost".into())));
        }
        let (state, diagnostic, artifacts) = output.finish(result);
        task.artifacts = artifacts;
        status(&mut task, state, diagnostic.map(Part::text));
        save(
            adapter,
            binding,
            principal,
            revision,
            task,
            questions.records,
        )
        .await?;
        return Ok(());
    }
}

async fn next_command(
    commands: &mut mpsc::Receiver<TurnCommand>,
    expiry: Option<tokio::time::Instant>,
) -> Option<TurnCommand> {
    match expiry {
        Some(deadline) => tokio::select! {
            command = commands.recv() => command,
            _ = tokio::time::sleep_until(deadline) => Some(TurnCommand::Cancel(None)),
        },
        None => commands.recv().await,
    }
}

pub(super) async fn save(
    adapter: &Adapter,
    binding: &Binding,
    principal: &str,
    revision: i64,
    task: Task,
    permissions: Vec<super::store::Permission>,
) -> Result<bool, AcpError> {
    let changed = adapter
        .store
        .transition_task(&binding.id, principal, revision, task, permissions)
        .await
        .map_err(persistence)?;
    if changed {
        adapter.notify();
    }
    Ok(changed)
}

pub(super) fn status(task: &mut Task, state: TaskState, part: Option<Part>) {
    task.status = TaskStatus {
        state,
        timestamp: Some(Utc::now().to_rfc3339()),
        message: part.map(|part| Message {
            message_id: Uuid::new_v4().to_string(),
            role: "ROLE_AGENT".into(),
            parts: vec![part],
            task_id: Some(task.id.clone()),
            context_id: Some(task.context_id.clone()),
            metadata: None,
        }),
    };
}

fn persistence(error: AetherError) -> AcpError {
    AcpError::Protocol(error.to_string())
}
