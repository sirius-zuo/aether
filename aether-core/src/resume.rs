use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Identity of one remote request that needs local human input. Typed requests
/// use their protocol request ID; ordinary text prompts use the remote status
/// message ID, falling back to a durable local generation when absent.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum GateIdentity {
    RequestId(String),
    StatusMessageId(String),
    Generation(u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GateKey {
    pub attempt_id: String,
    pub identity: GateIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateOption {
    pub id: String,
    pub label: String,
}

/// Local, durable representation of a remote input-required request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateRequest {
    pub key: GateKey,
    pub kind: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
    #[serde(default)]
    pub options: Vec<GateOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<String>,
}

/// User-facing decision input. The caller identifies the gate separately and
/// cannot provide a remote task, endpoint, or wire message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GateDecisionInput {
    Text {
        text: String,
    },
    Option {
        option_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

impl GateRequest {
    pub fn validate_input(&self, input: &GateDecisionInput) -> Result<LocalDecision, String> {
        match input {
            GateDecisionInput::Text { text } if !text.trim().is_empty() => {
                Ok(LocalDecision::Text { text: text.clone() })
            }
            GateDecisionInput::Text { .. } => Err("text decision cannot be empty".into()),
            GateDecisionInput::Option {
                option_id,
                value,
                reason,
            } => {
                if !self.options.iter().any(|option| option.id == *option_id) {
                    return Err(format!(
                        "option '{option_id}' is not offered by the current gate"
                    ));
                }
                Ok(LocalDecision::Option {
                    option_id: option_id.clone(),
                    value: value.clone(),
                    reason: reason.clone(),
                })
            }
        }
    }

    pub fn build_decision(
        &self,
        input: &GateDecisionInput,
        task_id: &str,
        context_id: &str,
    ) -> Result<GateDecision, String> {
        let decision = self.validate_input(input)?;
        let part = match &decision {
            LocalDecision::Text { text } => crate::a2a_client::Part::text(text.clone()),
            LocalDecision::Option {
                option_id,
                value,
                reason,
            } => {
                let GateIdentity::RequestId(request_id) = &self.key.identity else {
                    return Err("typed gate has no request ID".into());
                };
                let mut data = serde_json::json!({
                    "type": "approval.response", "version": 1,
                    "requestId": request_id, "optionId": option_id,
                });
                if let Some(value) = value {
                    data["value"] = value.clone();
                }
                if let Some(reason) = reason {
                    data["reason"] = Value::String(reason.clone());
                }
                crate::a2a_client::Part::data(data)
            }
        };
        let mut message = crate::a2a_client::Message::user(vec![part]);
        message.message_id = uuid::Uuid::new_v4().to_string();
        let outbound =
            crate::a2a_client::SendMessageRequest::follow_up(message, task_id, context_id);
        Ok(GateDecision { decision, outbound })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateState {
    Open,
    Decided,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxState {
    Pending,
    PossiblySent,
    DeliveryUnknown,
    Accepted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LocalDecision {
    Text {
        text: String,
    },
    Option {
        option_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// A decision and its already-serialized follow-up message are stored as one
/// outbox entry so recovery reuses the same message ID and body.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateDecision {
    pub decision: LocalDecision,
    pub outbound: crate::a2a_client::SendMessageRequest,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GateRecord {
    pub request: GateRequest,
    pub state: GateState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision: Option<GateDecision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outbox_state: Option<OutboxState>,
}

/// Payload carried in an `EnvelopeKind::Suspended` response (agent -> aether).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SuspendPayload {
    pub session_id: String,
    pub approval_id: String,
    pub kind: String,
    pub prompt: String,
    /// Absolute RFC3339 deadline the agent optionally sets for this gate. When
    /// present it wins over the node-level `gate_deadline_secs` default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate_deadline: Option<String>,
}

/// Human decision relayed by aether to the agent's `/aether/resume` endpoint.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApprovalDecision {
    Approved,
    Rejected { reason: Option<String> },
    Modified { payload: Value },
}

/// Body of a `POST /aether/resume` request (aether -> agent).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResumeRequest {
    pub session_id: String,
    pub approval_id: String,
    pub decision: ApprovalDecision,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suspend_payload_roundtrips() {
        let p = SuspendPayload {
            session_id: "s1".into(),
            approval_id: "a1".into(),
            kind: "tool_approval".into(),
            prompt: "Approve deleting file X?".into(),
            gate_deadline: None,
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: SuspendPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(p, back);
    }

    #[test]
    fn suspend_payload_carries_optional_gate_deadline() {
        let p = SuspendPayload {
            session_id: "s1".into(),
            approval_id: "a1".into(),
            kind: "phase_gate".into(),
            prompt: "ok?".into(),
            gate_deadline: Some("2030-01-01T00:00:00+00:00".into()),
        };
        let json = serde_json::to_value(&p).unwrap();
        assert_eq!(json["gate_deadline"], "2030-01-01T00:00:00+00:00");
        let back: SuspendPayload = serde_json::from_value(json).unwrap();
        assert_eq!(
            back.gate_deadline.as_deref(),
            Some("2030-01-01T00:00:00+00:00")
        );

        // Absent field deserializes to None AND is omitted on serialize (keeps
        // the golden fixture round-trip green).
        let none: SuspendPayload =
            serde_json::from_str(r#"{"session_id":"s","approval_id":"a","kind":"k","prompt":"p"}"#)
                .unwrap();
        assert_eq!(none.gate_deadline, None);
        assert!(serde_json::to_string(&none)
            .unwrap()
            .find("gate_deadline")
            .is_none());
    }

    #[test]
    fn resume_request_serializes_decision() {
        let req = ResumeRequest {
            session_id: "s1".into(),
            approval_id: "a1".into(),
            decision: ApprovalDecision::Rejected {
                reason: Some("no".into()),
            },
        };
        let json = serde_json::to_value(&req).unwrap();
        assert_eq!(json["decision"]["type"], "rejected");
        assert_eq!(json["decision"]["reason"], "no");
    }

    fn assert_fixture_roundtrip<T>(fixture: &str)
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
    {
        let expected: serde_json::Value = serde_json::from_str(fixture).unwrap();
        let parsed: T = serde_json::from_str(fixture).unwrap();
        let actual = serde_json::to_value(&parsed).unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn suspend_payload_matches_golden_fixture() {
        assert_fixture_roundtrip::<SuspendPayload>(include_str!(
            "../tests/fixtures/suspend_payload.json"
        ));
    }

    #[test]
    fn resume_request_matches_golden_fixtures() {
        assert_fixture_roundtrip::<ResumeRequest>(include_str!(
            "../tests/fixtures/resume_request_approved.json"
        ));
        assert_fixture_roundtrip::<ResumeRequest>(include_str!(
            "../tests/fixtures/resume_request_rejected.json"
        ));
        assert_fixture_roundtrip::<ResumeRequest>(include_str!(
            "../tests/fixtures/resume_request_modified.json"
        ));
    }

    #[test]
    fn a2a_decision_input_rejects_an_option_not_offered_by_current_gate() {
        let gate = GateRequest {
            key: GateKey {
                attempt_id: "a".into(),
                identity: GateIdentity::RequestId("r".into()),
            },
            kind: "approval".into(),
            prompt: "Proceed?".into(),
            details: None,
            options: vec![GateOption {
                id: "allow_once".into(),
                label: "Allow".into(),
            }],
            deadline: None,
        };
        assert!(gate
            .validate_input(&GateDecisionInput::Option {
                option_id: "reject".into(),
                value: None,
                reason: None,
            })
            .is_err());
    }

    #[test]
    fn a2a_option_decision_builds_request_scoped_data_part() {
        let gate = GateRequest {
            key: GateKey {
                attempt_id: "a".into(),
                identity: GateIdentity::RequestId("r17".into()),
            },
            kind: "tool_approval".into(),
            prompt: "Proceed?".into(),
            details: None,
            options: vec![GateOption {
                id: "allow_once".into(),
                label: "Allow".into(),
            }],
            deadline: None,
        };
        let decision = gate
            .build_decision(
                &GateDecisionInput::Option {
                    option_id: "allow_once".into(),
                    value: None,
                    reason: None,
                },
                "task-1",
                "context-1",
            )
            .unwrap();
        assert_eq!(decision.outbound.message.task_id.as_deref(), Some("task-1"));
        assert_eq!(
            decision.outbound.message.context_id.as_deref(),
            Some("context-1")
        );
        assert_eq!(
            decision.outbound.message.parts[0].data.as_ref().unwrap(),
            &serde_json::json!({
                "type": "approval.response", "version": 1, "requestId": "r17", "optionId": "allow_once"
            })
        );
    }
}
