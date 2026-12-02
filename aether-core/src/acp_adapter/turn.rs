use super::attachment::{AcpError, StopReason};
use crate::{Artifact, Part, TaskState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SessionDefaults {
    pub cwd: String,
    #[serde(default)]
    pub mcp_servers: Vec<Value>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PromptPart {
    #[serde(rename = "type")]
    kind: &'static str,
    text: String,
}

pub fn prompt_parts(parts: &[Part]) -> Result<Vec<PromptPart>, AcpError> {
    if parts.is_empty() {
        return Err(AcpError::Protocol(
            "a prompt requires at least one part".into(),
        ));
    }
    parts
        .iter()
        .map(|part| {
            let modes = (
                part.raw.as_ref(),
                part.url.as_ref(),
                part.text.as_ref(),
                part.data.as_ref(),
            );
            let (text, media) = match modes {
                (None, None, Some(text), None) => (text.clone(), "text/plain"),
                (None, None, None, Some(data)) => (data.to_string(), "application/json"),
                _ => {
                    return Err(AcpError::Protocol(
                        "only text and JSON prompt parts are supported".into(),
                    ))
                }
            };
            if part.media_type.as_deref().is_some_and(|mode| mode != media) {
                return Err(AcpError::Protocol("unsupported prompt media type".into()));
            }
            Ok(PromptPart { kind: "text", text })
        })
        .collect()
}

#[derive(Default)]
pub struct TurnOutput {
    text: String,
}

impl TurnOutput {
    pub fn update(&mut self, update: Value) -> Option<Value> {
        match update["sessionUpdate"].as_str() {
            Some("agent_message_chunk") if update["content"]["type"] == "text" => {
                if let Some(chunk) = update["content"]["text"].as_str() {
                    self.text.push_str(chunk);
                }
                None
            }
            Some("tool_call" | "tool_call_update") => Some(update),
            _ => None,
        }
    }

    pub fn finish(
        self,
        result: Result<StopReason, AcpError>,
    ) -> (TaskState, Option<String>, Vec<Artifact>) {
        let (state, reason) = match result {
            Ok(StopReason::EndTurn) => (TaskState::Completed, None),
            Ok(StopReason::Cancelled) => (TaskState::Canceled, None),
            Ok(reason) => (
                TaskState::Failed,
                Some(format!("ACP turn stopped: {}", reason.as_str())),
            ),
            Err(error) if error.is_auth_required() => {
                (TaskState::AuthRequired, Some(error.to_string()))
            }
            Err(error) => (TaskState::Failed, Some(error.to_string())),
        };
        (state, reason, self.artifacts(state == TaskState::Completed))
    }

    pub(crate) fn artifacts(&self, include_empty: bool) -> Vec<Artifact> {
        if self.text.is_empty() && !include_empty {
            Vec::new()
        } else {
            vec![Artifact {
                artifact_id: Some("response".into()),
                name: Some("Agent response".into()),
                parts: vec![Part::text(&self.text)],
                metadata: None,
            }]
        }
    }
}
