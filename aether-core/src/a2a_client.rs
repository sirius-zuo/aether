//! A2A 1.0 JSON-RPC client used at remote agent boundaries.
use reqwest::{header, Client, Url};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum A2aError {
    #[error("unsupported A2A protocol binding: {0}")]
    UnsupportedBinding(String),
    #[error("A2A service rejected the request ({code}): {message}")]
    Rejected {
        code: i64,
        message: String,
        data: Option<Value>,
    },
    #[error("request failed before it was sent: {0}")]
    PreSend(String),
    #[error("delivery status is unknown: {0}")]
    DeliveryUnknown(String),
    #[error("A2A protocol error: {0}")]
    Protocol(String),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentCard {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub supported_interfaces: Vec<AgentInterface>,
    #[serde(default)]
    pub skills: Vec<AgentSkill>,
    #[serde(default)]
    pub default_input_modes: Vec<String>,
    #[serde(default)]
    pub default_output_modes: Vec<String>,
    #[serde(default)]
    pub security_schemes: std::collections::HashMap<String, Value>,
    #[serde(default)]
    pub security_requirements: Vec<Value>,
}

impl AgentCard {
    /// Check that the configured credential can satisfy an advertised A2A 1.0
    /// bearer requirement. The wire fields remain opaque so non-bearer schemes
    /// round-trip without being misrepresented as OpenAPI objects.
    pub fn validate_bearer_credential(&self, configured: bool) -> Result<(), String> {
        let bearer_names: std::collections::HashSet<&str> = self
            .security_schemes
            .iter()
            .filter_map(|(name, scheme)| {
                let definition = scheme.as_object()?;
                if definition.len() != 1 || !definition.contains_key("httpAuthSecurityScheme") {
                    return None;
                }
                definition
                    .get("httpAuthSecurityScheme")
                    .and_then(|definition| definition.get("scheme"))
                    .and_then(Value::as_str)
                    .filter(|value| value.eq_ignore_ascii_case("bearer"))
                    .map(|_| name.as_str())
            })
            .collect();
        let bearer_requirement = self.security_requirements.iter().any(|requirement| {
            let Some(schemes) = requirement.get("schemes").and_then(Value::as_object) else {
                return false;
            };
            schemes.len() == 1
                && schemes
                    .keys()
                    .any(|name| bearer_names.contains(name.as_str()))
        });
        let has_anonymous_alternative = self.security_requirements.iter().any(|requirement| {
            requirement
                .get("schemes")
                .and_then(Value::as_object)
                .is_some_and(serde_json::Map::is_empty)
        });
        if configured && !bearer_requirement {
            return Err("configured bearer credential is not referenced by an advertised A2A security requirement".into());
        }
        if !configured && !self.security_requirements.is_empty() && !has_anonymous_alternative {
            return Err(
                "agent card requires authentication but no destination credential is configured"
                    .into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct AgentInterface {
    pub url: String,
    pub protocol_binding: String,
    pub protocol_version: String,
    #[serde(default)]
    pub tenant: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentSkill {
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub input_modes: Vec<String>,
    #[serde(default)]
    pub output_modes: Vec<String>,
}

/// Card plus the selected JSON-RPC endpoint. Safe to persist: it contains no credentials.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ResolvedAgent {
    pub card: AgentCard,
    pub interface: AgentInterface,
}

#[derive(Clone)]
struct ScopedCredential {
    origin: String,
    token: String,
}

#[derive(Clone)]
pub struct A2aClient {
    http: Client,
    credential: Option<ScopedCredential>,
}

impl Default for A2aClient {
    fn default() -> Self {
        Self::new()
    }
}

impl A2aClient {
    pub fn new() -> Self {
        Self {
            http: Client::builder()
                .timeout(Duration::from_secs(300))
                .build()
                .expect("reqwest client"),
            credential: None,
        }
    }

    /// Configure a bearer token for exactly one URL origin (scheme, host and port).
    pub fn with_bearer_for_origin(
        mut self,
        origin_url: &str,
        token: impl Into<String>,
    ) -> Result<Self, A2aError> {
        let origin = Url::parse(origin_url).map_err(|e| A2aError::Protocol(e.to_string()))?;
        self.credential = Some(ScopedCredential {
            origin: origin.origin().ascii_serialization(),
            token: token.into(),
        });
        Ok(self)
    }

    pub async fn fetch_card(&self, card_url: &str) -> Result<ResolvedAgent, A2aError> {
        let response = self
            .request(self.http.get(card_url), card_url, false)
            .send()
            .await
            .map_err(|e| A2aError::PreSend(e.to_string()))?;
        if !response.status().is_success() {
            return Err(A2aError::Protocol(format!(
                "card request returned {}",
                response.status()
            )));
        }
        let card: AgentCard = response
            .json()
            .await
            .map_err(|e| A2aError::Protocol(format!("invalid agent card: {e}")))?;
        let interface = card
            .supported_interfaces
            .iter()
            .find(|i| {
                i.protocol_version.starts_with("1.")
                    && matches!(
                        i.protocol_binding.to_ascii_lowercase().as_str(),
                        "jsonrpc" | "json-rpc"
                    )
            })
            .cloned()
            .ok_or_else(|| {
                A2aError::UnsupportedBinding(
                    "no compatible A2A 1.x JSON-RPC interface advertised".into(),
                )
            })?;
        Ok(ResolvedAgent { card, interface })
    }

    pub async fn send_message(
        &self,
        interface: &AgentInterface,
        request: SendMessageRequest,
    ) -> Result<SendOutcome, A2aError> {
        self.ensure_binding(interface)?;
        let mut message = request.message;
        if message.message_id.is_empty() {
            message.message_id = Uuid::new_v4().to_string();
        }
        let mut params = json!({"message": message, "configuration": {"returnImmediately": true}});
        if let Some(tenant) = &interface.tenant {
            params["tenant"] = json!(tenant);
        }
        let value = self.rpc(&interface.url, "SendMessage", params).await?;
        if let Some(message) = value.get("message") {
            return serde_json::from_value(message.clone())
                .map(SendOutcome::Message)
                .map_err(|e| A2aError::Protocol(format!("invalid Message result: {e}")));
        }
        if let Some(task) = value.get("task") {
            return serde_json::from_value(task.clone())
                .map(SendOutcome::Task)
                .map_err(|e| A2aError::Protocol(format!("invalid Task result: {e}")));
        }
        Err(A2aError::Protocol(
            "SendMessage result contains neither message nor task".into(),
        ))
    }

    pub async fn get_task(
        &self,
        interface: &AgentInterface,
        task_id: &str,
        history_length: Option<u32>,
    ) -> Result<Task, A2aError> {
        self.ensure_binding(interface)?;
        let mut params = json!({"id": task_id});
        if let Some(n) = history_length {
            params["historyLength"] = json!(n);
        }
        let value = self.rpc(&interface.url, "GetTask", params).await?;
        serde_json::from_value(value)
            .map_err(|e| A2aError::Protocol(format!("invalid Task result: {e}")))
    }

    pub async fn cancel_task(
        &self,
        interface: &AgentInterface,
        task_id: &str,
    ) -> Result<Task, A2aError> {
        self.ensure_binding(interface)?;
        let value = self
            .rpc(&interface.url, "CancelTask", json!({"id": task_id}))
            .await?;
        serde_json::from_value(value)
            .map_err(|e| A2aError::Protocol(format!("invalid Task result: {e}")))
    }

    fn ensure_binding(&self, interface: &AgentInterface) -> Result<(), A2aError> {
        if interface.protocol_version.starts_with("1.")
            && matches!(
                interface.protocol_binding.to_ascii_lowercase().as_str(),
                "jsonrpc" | "json-rpc"
            )
        {
            Ok(())
        } else {
            Err(A2aError::UnsupportedBinding(
                interface.protocol_binding.clone(),
            ))
        }
    }

    fn request(
        &self,
        request: reqwest::RequestBuilder,
        url: &str,
        rpc: bool,
    ) -> reqwest::RequestBuilder {
        let mut request = request;
        if rpc {
            request = request.header("A2A-Version", "1.0");
        }
        if let Some(credential) = &self.credential {
            if Url::parse(url)
                .ok()
                .map(|u| u.origin().ascii_serialization())
                == Some(credential.origin.clone())
            {
                request = request.bearer_auth(&credential.token);
            }
        }
        request
    }

    async fn rpc(&self, url: &str, method: &str, params: Value) -> Result<Value, A2aError> {
        let id = Uuid::new_v4().to_string();
        let req = json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params});
        let response = self
            .request(
                self.http
                    .post(url)
                    .header(header::CONTENT_TYPE, "application/json")
                    .json(&req),
                url,
                true,
            )
            .send()
            .await
            .map_err(|e| {
                if e.is_connect() {
                    A2aError::PreSend(e.to_string())
                } else {
                    A2aError::DeliveryUnknown(e.to_string())
                }
            })?;
        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|e| A2aError::Protocol(format!("invalid RPC response: {e}")))?;
        if body["jsonrpc"] != "2.0" || body["id"] != id {
            return Err(A2aError::Protocol(
                "JSON-RPC version or response id mismatch".into(),
            ));
        }
        if let Some(error) = body.get("error") {
            return Err(A2aError::Rejected {
                code: error["code"].as_i64().unwrap_or(-32603),
                message: error["message"]
                    .as_str()
                    .unwrap_or("JSON-RPC error")
                    .to_owned(),
                data: error.get("data").cloned(),
            });
        }
        if !status.is_success() {
            return Err(A2aError::Rejected {
                code: status.as_u16() as i64,
                message: status.to_string(),
                data: Some(body),
            });
        }
        body.get("result")
            .cloned()
            .ok_or_else(|| A2aError::Protocol("JSON-RPC response has no result".into()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub message_id: String,
    pub role: String,
    #[serde(default)]
    pub parts: Vec<Part>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}
impl Message {
    pub fn user(parts: Vec<Part>) -> Self {
        Self {
            message_id: String::new(),
            role: "ROLE_USER".into(),
            parts,
            task_id: None,
            context_id: None,
            metadata: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Part {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
}
impl Part {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            text: Some(text.into()),
            raw: None,
            url: None,
            data: None,
            filename: None,
            media_type: None,
            metadata: None,
        }
    }
    pub fn data(data: Value) -> Self {
        Self {
            text: None,
            raw: None,
            url: None,
            data: Some(data),
            filename: None,
            media_type: None,
            metadata: None,
        }
    }
    pub fn file_url(
        url: impl Into<String>,
        filename: Option<String>,
        media_type: Option<String>,
    ) -> Self {
        Self {
            text: None,
            raw: None,
            url: Some(url.into()),
            data: None,
            filename,
            media_type,
            metadata: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SendMessageRequest {
    pub message: Message,
}
impl SendMessageRequest {
    pub fn new(message: Message) -> Self {
        Self { message }
    }
    pub fn follow_up(
        mut message: Message,
        task_id: impl Into<String>,
        context_id: impl Into<String>,
    ) -> Self {
        message.task_id = Some(task_id.into());
        message.context_id = Some(context_id.into());
        Self { message }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    pub id: String,
    #[serde(default)]
    pub context_id: String,
    pub status: TaskStatus,
    #[serde(default)]
    pub artifacts: Vec<Artifact>,
    #[serde(default)]
    pub history: Vec<Message>,
    #[serde(default)]
    pub metadata: Option<Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TaskStatus {
    pub state: TaskState,
    #[serde(default)]
    pub message: Option<Message>,
    #[serde(default)]
    pub timestamp: Option<String>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum TaskState {
    #[serde(rename = "TASK_STATE_UNSPECIFIED")]
    Unspecified,
    #[serde(rename = "TASK_STATE_SUBMITTED")]
    Submitted,
    #[serde(rename = "TASK_STATE_WORKING")]
    Working,
    #[serde(rename = "TASK_STATE_COMPLETED")]
    Completed,
    #[serde(rename = "TASK_STATE_FAILED")]
    Failed,
    #[serde(rename = "TASK_STATE_CANCELED")]
    Canceled,
    #[serde(rename = "TASK_STATE_REJECTED")]
    Rejected,
    #[serde(rename = "TASK_STATE_INPUT_REQUIRED")]
    InputRequired,
    #[serde(rename = "TASK_STATE_AUTH_REQUIRED")]
    AuthRequired,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Artifact {
    #[serde(default)]
    pub artifact_id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub parts: Vec<Part>,
    #[serde(default)]
    pub metadata: Option<Value>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum SendOutcome {
    Message(Message),
    Task(Task),
}
#[derive(Clone, Debug, PartialEq)]
pub enum NodeOutput {
    Single(NodeValue),
    Artifacts(Vec<Artifact>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum NodeValue {
    Text(String),
    Data(Value),
    File {
        raw: Option<String>,
        url: Option<String>,
        filename: Option<String>,
        media_type: Option<String>,
    },
}
impl Part {
    pub fn node_value(&self) -> Option<NodeValue> {
        if let Some(text) = &self.text {
            Some(NodeValue::Text(text.clone()))
        } else if let Some(data) = &self.data {
            Some(NodeValue::Data(data.clone()))
        } else if self.raw.is_some() || self.url.is_some() {
            Some(NodeValue::File {
                raw: self.raw.clone(),
                url: self.url.clone(),
                filename: self.filename.clone(),
                media_type: self.media_type.clone(),
            })
        } else {
            None
        }
    }
}
impl Task {
    pub fn node_output(&self) -> Option<NodeOutput> {
        if self.artifacts.len() == 1 && self.artifacts[0].parts.len() == 1 {
            self.artifacts[0].parts[0]
                .node_value()
                .map(NodeOutput::Single)
        } else if !self.artifacts.is_empty() {
            Some(NodeOutput::Artifacts(self.artifacts.clone()))
        } else {
            None
        }
    }
}
