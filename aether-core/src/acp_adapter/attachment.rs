use super::turn::{PromptPart, SessionDefaults};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, path::Path, time::Duration};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, watch},
    time::timeout,
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{client::IntoClientRequest, protocol::WebSocketConfig, Message},
    MaybeTlsStream, WebSocketStream,
};

const CONTROL_TIMEOUT: Duration = Duration::from_secs(15);
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Ack<T> = oneshot::Sender<Result<T, AcpError>>;

#[derive(Clone)]
pub struct AttachmentConfig {
    pub url: String,
    pub bearer: String,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum AcpError {
    #[error("ACP attachment lost or unavailable: {0}")]
    Transport(String),
    #[error("ACP request failed ({code}): {message}")]
    Remote { code: i64, message: String },
    #[error("ACP protocol error: {0}")]
    Protocol(String),
}

impl AcpError {
    pub fn is_auth_required(&self) -> bool {
        matches!(self, Self::Remote { code: -32000, .. })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    MaxTokens,
    MaxTurnRequests,
    Refusal,
    Cancelled,
}

impl StopReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::EndTurn => "end_turn",
            Self::MaxTokens => "max_tokens",
            Self::MaxTurnRequests => "max_turn_requests",
            Self::Refusal => "refusal",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Initialization {
    protocol_version: u16,
    #[serde(default)]
    agent_capabilities: Capabilities,
    agent_info: Option<Value>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Capabilities {
    #[serde(default)]
    load_session: bool,
}

#[derive(Clone)]
pub struct Attachment {
    commands: mpsc::Sender<Command>,
    lost: watch::Receiver<Option<AcpError>>,
    load_session: bool,
    pub agent_info: Option<Value>,
}

pub enum TurnEvent {
    Update(Value),
    Permission(PermissionRequest),
    Finished(Result<StopReason, AcpError>),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    pub name: String,
    pub kind: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PermissionParams {
    session_id: String,
    tool_call: Value,
    options: Vec<PermissionOption>,
}

pub struct PermissionRequest {
    pub tool_call: Value,
    pub options: Vec<PermissionOption>,
    pub callback: PermissionCallback,
}

#[derive(Clone)]
pub struct PermissionCallback {
    session: String,
    turn: u64,
    id: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionDelivery {
    Written,
    TurnFinished,
}

impl PermissionCallback {
    pub async fn respond(
        &self,
        attachment: &Attachment,
        choice: Option<&str>,
    ) -> Result<PermissionDelivery, AcpError> {
        let result = match choice {
            Some(id) => json!({"outcome":{"outcome":"selected","optionId":id}}),
            None => json!({"outcome":{"outcome":"cancelled"}}),
        };
        attachment
            .command(|ack| Command::Permission {
                callback: self.clone(),
                result,
                ack,
            })
            .await
    }
}

pub struct Turn {
    attachment: Attachment,
    session: String,
    id: u64,
    events: mpsc::UnboundedReceiver<TurnEvent>,
}

impl Turn {
    pub async fn next(&mut self) -> Option<TurnEvent> {
        self.events.recv().await
    }

    pub fn cancellation(&self) -> TurnCancellation {
        TurnCancellation {
            attachment: self.attachment.clone(),
            session: self.session.clone(),
            id: self.id,
        }
    }

    pub async fn cancel(&self) -> Result<(), AcpError> {
        self.cancellation().cancel().await
    }
}

#[derive(Clone)]
pub struct TurnCancellation {
    attachment: Attachment,
    session: String,
    id: u64,
}

impl TurnCancellation {
    pub async fn cancel(&self) -> Result<(), AcpError> {
        self.attachment
            .command(|ack| Command::Cancel {
                session: self.session.clone(),
                turn: self.id,
                ack,
            })
            .await
    }
}

enum Command {
    Call {
        method: &'static str,
        params: Value,
        ack: Ack<Value>,
    },
    Prompt {
        session: String,
        parts: Vec<PromptPart>,
        events: mpsc::UnboundedSender<TurnEvent>,
        ack: Ack<u64>,
    },
    Cancel {
        session: String,
        turn: u64,
        ack: Ack<()>,
    },
    Permission {
        callback: PermissionCallback,
        result: Value,
        ack: Ack<PermissionDelivery>,
    },
    Close,
}

impl Attachment {
    pub async fn connect(config: &AttachmentConfig) -> Result<Self, AcpError> {
        let url = reqwest::Url::parse(&config.url).map_err(protocol)?;
        let loopback = url.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if (url.scheme() != "wss" && !(url.scheme() == "ws" && loopback))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(protocol(
                "expected a fixed WSS address or a loopback WS address",
            ));
        }
        if config.bearer.is_empty() {
            return Err(protocol("attachment credential is empty"));
        }
        let mut request = config
            .url
            .as_str()
            .into_client_request()
            .map_err(protocol)?;
        let mut authorization = format!("Bearer {}", config.bearer)
            .parse::<tokio_tungstenite::tungstenite::http::HeaderValue>()
            .map_err(|_| protocol("invalid attachment credential"))?;
        authorization.set_sensitive(true);
        request.headers_mut().insert("authorization", authorization);
        let limits = WebSocketConfig {
            max_message_size: Some(8 * 1024 * 1024),
            max_frame_size: Some(8 * 1024 * 1024),
            ..WebSocketConfig::default()
        };
        let (socket, _) = timeout(
            CONTROL_TIMEOUT,
            connect_async_with_config(request, Some(limits), true),
        )
        .await
        .map_err(|_| transport("WebSocket handshake timed out"))?
        .map_err(|_| transport("WebSocket handshake failed"))?;
        let (commands, incoming) = mpsc::channel(64);
        let (closed, lost) = watch::channel(None);
        tokio::spawn(run(socket, incoming, closed));
        let mut attachment = Self {
            commands,
            lost,
            load_session: false,
            agent_info: None,
        };
        let response = attachment
            .call(
                "initialize",
                json!({"protocolVersion":1,"clientCapabilities":{},
            "clientInfo":{"name":"aether","version":env!("CARGO_PKG_VERSION")}}),
            )
            .await?;
        let init: Initialization = serde_json::from_value(response).map_err(protocol)?;
        if init.protocol_version != 1 {
            return Err(protocol("ACP peer did not negotiate protocol version 1"));
        }
        attachment.load_session = init.agent_capabilities.load_session;
        attachment.agent_info = init.agent_info;
        Ok(attachment)
    }

    pub fn is_live(&self) -> bool {
        self.lost.borrow().is_none()
    }

    pub async fn disconnected(&self) -> AcpError {
        let mut lost = self.lost.clone();
        let reason = match lost.wait_for(|reason| reason.is_some()).await {
            Ok(reason) => reason
                .as_ref()
                .cloned()
                .unwrap_or_else(|| transport("connection owner stopped")),
            Err(_) => transport("connection owner stopped"),
        };
        reason
    }

    pub async fn close(&self) {
        let _ = self.commands.send(Command::Close).await;
    }

    pub async fn new_session(&self, defaults: &SessionDefaults) -> Result<String, AcpError> {
        validate_cwd(defaults)?;
        let value = self
            .call(
                "session/new",
                json!({"cwd":defaults.cwd,"mcpServers":defaults.mcp_servers}),
            )
            .await?;
        value["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| protocol("session/new did not return a session ID"))
    }

    pub async fn load_session(
        &self,
        session: &str,
        defaults: &SessionDefaults,
    ) -> Result<(), AcpError> {
        validate_cwd(defaults)?;
        if !self.load_session {
            return Err(protocol(
                "session continuity cannot be restored by this ACP peer",
            ));
        }
        self.call(
            "session/load",
            json!({"sessionId":session,"cwd":defaults.cwd,"mcpServers":defaults.mcp_servers}),
        )
        .await
        .map(|_| ())
    }

    pub async fn prompt(&self, session: &str, parts: Vec<PromptPart>) -> Result<Turn, AcpError> {
        let (send, events) = mpsc::unbounded_channel();
        let id = self
            .command(|ack| Command::Prompt {
                session: session.to_owned(),
                parts,
                events: send,
                ack,
            })
            .await?;
        Ok(Turn {
            attachment: self.clone(),
            session: session.to_owned(),
            id,
            events,
        })
    }

    async fn call(&self, method: &'static str, params: Value) -> Result<Value, AcpError> {
        self.command(|ack| Command::Call {
            method,
            params,
            ack,
        })
        .await
    }

    async fn command<T>(&self, command: impl FnOnce(Ack<T>) -> Command) -> Result<T, AcpError> {
        let (ack, result) = oneshot::channel();
        timeout(CONTROL_TIMEOUT, async {
            self.commands
                .send(command(ack))
                .await
                .map_err(|_| transport("connection owner stopped"))?;
            result
                .await
                .map_err(|_| transport("connection owner stopped"))?
        })
        .await
        .map_err(|_| transport("command timed out; delivery may be uncertain"))?
    }
}

struct ActiveTurn {
    id: u64,
    events: mpsc::UnboundedSender<TurnEvent>,
    callbacks: Vec<Value>,
}

#[derive(Default)]
struct Owner {
    sequence: u64,
    calls: HashMap<u64, Ack<Value>>,
    prompts: HashMap<u64, String>,
    turns: HashMap<String, ActiveTurn>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PromptResult {
    stop_reason: StopReason,
}

async fn run(
    mut socket: Socket,
    mut commands: mpsc::Receiver<Command>,
    lost: watch::Sender<Option<AcpError>>,
) {
    let mut owner = Owner::default();
    let failure = loop {
        let result = tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Close) | None => break transport("connection owner closed"),
                Some(command) => owner.command(&mut socket, command).await,
            },
            frame = socket.next() => match frame {
                Some(Ok(Message::Text(text))) => match serde_json::from_str(&text) {
                    Ok(value) => owner.receive(&mut socket, value).await,
                    Err(error) => Err(protocol(error)),
                },
                Some(Ok(Message::Ping(_))) => timeout(CONTROL_TIMEOUT, socket.flush()).await
                    .map_err(|_| transport("WebSocket ping response timed out"))
                    .and_then(|result| result.map_err(transport)),
                Some(Ok(Message::Pong(_))) => Ok(()),
                Some(Ok(Message::Close(_))) | None => break transport("peer closed the attachment"),
                Some(Ok(_)) => Err(protocol("expected a WebSocket text frame")),
                Some(Err(error)) => Err(transport(error)),
            },
        };
        if let Err(error) = result {
            break error;
        }
    };
    lost.send_replace(Some(failure.clone()));
    for (_, reply) in owner.calls {
        let _ = reply.send(Err(failure.clone()));
    }
    for (_, turn) in owner.turns {
        let _ = turn.events.send(TurnEvent::Finished(Err(failure.clone())));
    }
    let _ = timeout(CONTROL_TIMEOUT, socket.close(None)).await;
}

impl Owner {
    fn next_id(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    async fn command(&mut self, socket: &mut Socket, command: Command) -> Result<(), AcpError> {
        match command {
            Command::Call {
                method,
                params,
                ack,
            } => {
                self.calls.retain(|_, reply| !reply.is_closed());
                if ack.is_closed() {
                    return Ok(());
                }
                let id = self.next_id();
                self.calls.insert(id, ack);
                send(
                    socket,
                    json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
                )
                .await
            }
            Command::Prompt {
                session,
                parts,
                events,
                ack,
            } => {
                if ack.is_closed() {
                    return Ok(());
                }
                if self.turns.contains_key(&session) {
                    let _ = ack.send(Err(protocol("ACP session already has an active turn")));
                    return Ok(());
                }
                let id = self.next_id();
                self.prompts.insert(id, session.clone());
                self.turns.insert(
                    session.clone(),
                    ActiveTurn {
                        id,
                        events,
                        callbacks: Vec::new(),
                    },
                );
                let result = send(
                    socket,
                    json!({"jsonrpc":"2.0","id":id,"method":"session/prompt",
                    "params":{"sessionId":session,"prompt":parts}}),
                )
                .await;
                let _ = ack.send(result.clone().map(|_| id));
                result
            }
            Command::Cancel { session, turn, ack } => {
                if ack.is_closed() {
                    return Ok(());
                }
                if !self
                    .turns
                    .get(&session)
                    .is_some_and(|active| active.id == turn)
                {
                    let _ = ack.send(Err(protocol("ACP turn is no longer active")));
                    return Ok(());
                }
                let result = send(socket, json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":session}})).await;
                let _ = ack.send(result.clone());
                result
            }
            Command::Permission {
                callback,
                result,
                ack,
            } => {
                if ack.is_closed() {
                    return Ok(());
                }
                let Some(turn) = self
                    .turns
                    .get_mut(&callback.session)
                    .filter(|turn| turn.id == callback.turn)
                else {
                    let _ = ack.send(Ok(PermissionDelivery::TurnFinished));
                    return Ok(());
                };
                let Some(position) = turn.callbacks.iter().position(|id| *id == callback.id) else {
                    let _ = ack.send(Err(protocol(
                        "permission callback has already been settled",
                    )));
                    return Ok(());
                };
                turn.callbacks.swap_remove(position);
                let result = send(
                    socket,
                    json!({"jsonrpc":"2.0","id":callback.id,"result":result}),
                )
                .await;
                let _ = ack.send(result.clone().map(|()| PermissionDelivery::Written));
                result
            }
            Command::Close => unreachable!("handled by the socket loop"),
        }
    }

    async fn receive(&mut self, socket: &mut Socket, value: Value) -> Result<(), AcpError> {
        if value["jsonrpc"] != "2.0" {
            return Err(protocol("invalid JSON-RPC version"));
        }
        let id = value.get("id").filter(|id| !id.is_null());
        if let Some(method) = value["method"].as_str() {
            match (method, id) {
                ("session/update", None) => {
                    let params = &value["params"];
                    if let Some(turn) = params["sessionId"]
                        .as_str()
                        .and_then(|id| self.turns.get(id))
                    {
                        let _ = turn
                            .events
                            .send(TurnEvent::Update(params["update"].clone()));
                    }
                }
                ("session/request_permission", Some(id)) => {
                    let params =
                        serde_json::from_value::<PermissionParams>(value["params"].clone());
                    if let Ok(params) = params {
                        if let Some(turn) = self.turns.get_mut(&params.session_id) {
                            if turn.callbacks.contains(id) {
                                return Err(protocol("duplicate outstanding permission callback"));
                            }
                            turn.callbacks.push(id.clone());
                            if turn
                                .events
                                .send(TurnEvent::Permission(PermissionRequest {
                                    tool_call: params.tool_call,
                                    options: params.options,
                                    callback: PermissionCallback {
                                        session: params.session_id,
                                        turn: turn.id,
                                        id: id.clone(),
                                    },
                                }))
                                .is_ok()
                            {
                                return Ok(());
                            }
                            turn.callbacks.pop();
                        }
                    }
                    return send(socket, json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":"permission requires an active ACP turn"}})).await;
                }
                (_, Some(id)) => {
                    return send(socket, json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"client method not supported"}})).await;
                }
                _ => {}
            }
        } else if let Some(id) = id.and_then(Value::as_u64) {
            let result = rpc_result(value);
            if let Some(reply) = self.calls.remove(&id) {
                let _ = reply.send(result);
            } else if let Some(session) = self.prompts.remove(&id) {
                if let Some(turn) = self.turns.remove(&session) {
                    let reason = result
                        .and_then(|result| {
                            serde_json::from_value::<PromptResult>(result).map_err(protocol)
                        })
                        .map(|result| result.stop_reason);
                    let _ = turn.events.send(TurnEvent::Finished(reason));
                }
            }
        }
        Ok(())
    }
}

fn validate_cwd(defaults: &SessionDefaults) -> Result<(), AcpError> {
    if Path::new(&defaults.cwd).is_absolute() {
        Ok(())
    } else {
        Err(protocol("agent-side working directory must be absolute"))
    }
}

fn rpc_result(value: Value) -> Result<Value, AcpError> {
    if let Some(error) = value.get("error") {
        Err(AcpError::Remote {
            code: error["code"].as_i64().unwrap_or(-32603),
            message: error["message"]
                .as_str()
                .unwrap_or("unspecified error")
                .to_owned(),
        })
    } else {
        value
            .get("result")
            .cloned()
            .ok_or_else(|| protocol("response omitted its result"))
    }
}

async fn send(socket: &mut Socket, envelope: Value) -> Result<(), AcpError> {
    timeout(
        CONTROL_TIMEOUT,
        socket.send(Message::Text(envelope.to_string())),
    )
    .await
    .map_err(|_| transport("WebSocket write timed out"))?
    .map_err(transport)
}

fn transport(error: impl std::fmt::Display) -> AcpError {
    AcpError::Transport(error.to_string())
}

fn protocol(error: impl std::fmt::Display) -> AcpError {
    AcpError::Protocol(error.to_string())
}
