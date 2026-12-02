use super::{
    attachment::{AcpError, Attachment, PermissionCallback, PermissionDelivery, PermissionRequest},
    rpc::status,
    store::{Permission, PermissionState},
};
use crate::{Message, Part, Task, TaskState};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Answer {
    #[serde(rename = "type")]
    kind: String,
    version: u32,
    pub(super) request_id: String,
    pub(super) option_id: String,
}

impl Answer {
    pub(super) fn parse(message: &Message) -> Result<Self, String> {
        let [part] = message.parts.as_slice() else {
            return Err("a permission answer requires one approval.response data part".into());
        };
        if part.text.is_some() || part.url.is_some() || part.raw.is_some() {
            return Err("a typed approval is required".into());
        }
        let answer: Self = serde_json::from_value(part.data.clone().unwrap_or(Value::Null))
            .map_err(|_| "invalid approval.response body")?;
        if answer.kind != "approval.response"
            || answer.version != 1
            || answer.request_id.is_empty()
            || answer.option_id.is_empty()
            || message.context_id.as_deref().is_none_or(str::is_empty)
            || message.message_id.is_empty()
        {
            return Err(
                "approval.response requires a message, context, request and option ID".into(),
            );
        }
        Ok(answer)
    }
}

#[derive(Default)]
pub(super) struct Questions {
    pub(super) records: Vec<Permission>,
    callbacks: HashMap<String, PermissionCallback>,
}

impl Questions {
    pub(super) fn queue(&mut self, request: PermissionRequest) -> Result<(), AcpError> {
        let mut option_ids = HashSet::new();
        if request.options.is_empty()
            || request
                .options
                .iter()
                .any(|option| option.option_id.is_empty() || !option_ids.insert(&option.option_id))
        {
            return Err(AcpError::Protocol(
                "ACP permission options must have unique, non-empty IDs".into(),
            ));
        }
        let id = Uuid::new_v4().to_string();
        let options: Vec<_> = request
            .options
            .iter()
            .map(|option| {
                json!({
                    "id": option.option_id, "label": option.name, "kind": option.kind
                })
            })
            .collect();
        let title = request.tool_call["title"]
            .as_str()
            .unwrap_or("Allow this action?");
        self.records.push(Permission {
            id: id.clone(),
            state: PermissionState::Open,
            details: json!({"type":"approval.request","version":1,"kind":"tool_approval",
                "requestId":id,"prompt":title,"options":options,
                "details":{"toolCall":request.tool_call,"options":options}}),
            decision_message_id: None,
            selected_option: None,
        });
        self.callbacks.insert(id, request.callback);
        Ok(())
    }

    pub(super) fn publish(&mut self, task: &mut Task, timeout: Option<u32>) {
        let Some(first) = self
            .records
            .iter_mut()
            .find(|question| question.state == PermissionState::Open)
        else {
            status(task, TaskState::Working, None);
            return;
        };
        let already_visible = task.status.message.as_ref().is_some_and(|message| {
            task.status.state == TaskState::InputRequired && message.message_id == first.id
        });
        if !already_visible {
            if let Some(seconds) = timeout {
                first.details["deadline"] = json!((Utc::now()
                    + chrono::Duration::seconds(i64::from(seconds)))
                .to_rfc3339());
            }
            status(
                task,
                TaskState::InputRequired,
                Some(Part::data(first.details.clone())),
            );
            if let Some(message) = &mut task.status.message {
                message.message_id = first.id.clone();
            }
        }
    }

    pub(super) fn selected(&self, answer: &Answer) -> Result<usize, String> {
        let (index, front) = self
            .records
            .iter()
            .enumerate()
            .find(|(_, permission)| permission.state == PermissionState::Open)
            .ok_or("task has no open input request")?;
        if deadline(front).is_some_and(|deadline| Utc::now() >= deadline) {
            return Err("permission request has expired".into());
        }
        if front.id != answer.request_id {
            return Err("permission request is stale or is not currently visible".into());
        }
        let offered = front.details["options"].as_array().is_some_and(|options| {
            options
                .iter()
                .any(|option| option["id"] == answer.option_id)
        });
        if !offered {
            return Err("option was not offered for this permission".into());
        }
        Ok(index)
    }

    pub(super) fn expiry(&self) -> Option<tokio::time::Instant> {
        let deadline = self
            .records
            .iter()
            .find(|question| question.state == PermissionState::Open)
            .and_then(deadline)?;
        let duration = (deadline - Utc::now()).to_std().unwrap_or_default();
        Some(tokio::time::Instant::now() + duration)
    }

    pub(super) async fn signal(
        &mut self,
        attachment: &Attachment,
        id: &str,
        option: &str,
    ) -> Result<PermissionDelivery, AcpError> {
        let callback = self
            .callbacks
            .remove(id)
            .ok_or_else(|| AcpError::Transport("permission callback is unavailable".into()))?;
        callback.respond(attachment, Some(option)).await
    }

    pub(super) fn close_open(&mut self) {
        for question in &mut self.records {
            if question.state == PermissionState::Open {
                question.state = PermissionState::Closed;
            }
        }
    }

    pub(super) async fn cancel_callbacks(
        &mut self,
        attachment: &Attachment,
    ) -> Result<(), AcpError> {
        for question in &self.records {
            if let Some(callback) = self.callbacks.remove(&question.id) {
                callback.respond(attachment, None).await?;
            }
        }
        Ok(())
    }
}

fn deadline(permission: &Permission) -> Option<DateTime<Utc>> {
    permission.details["deadline"]
        .as_str()
        .and_then(|value| DateTime::parse_from_rfc3339(value).ok())
        .map(|value| value.with_timezone(&Utc))
}
