//! Durable workflow status exposed by the MCP `get_result` tool.

use aether_core::execution_store::{ExecutionStatus, ExecutionStore};
use aether_core::Outcome;
use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum JobState {
    Running,
    Done { result: Outcome },
}

#[derive(Clone)]
pub struct JobStore {
    executions: ExecutionStore,
}

impl JobStore {
    pub fn new(executions: ExecutionStore) -> Self {
        Self { executions }
    }

    pub async fn get(&self, id: &Uuid) -> Result<Option<JobState>, aether_core::AetherError> {
        let Some((execution, nodes)) = self.executions.load_execution(&id.to_string()).await?
        else {
            return Ok(None);
        };
        let state = match execution.status {
            ExecutionStatus::Planning | ExecutionStatus::Running => JobState::Running,
            ExecutionStatus::Suspended => JobState::Done {
                result: Outcome::Suspended { workflow_id: *id },
            },
            ExecutionStatus::Succeeded => {
                let value = execution
                    .result
                    .as_deref()
                    .and_then(|raw| serde_json::from_str(raw).ok())
                    .unwrap_or(serde_json::Value::Null);
                JobState::Done {
                    result: Outcome::Success(value),
                }
            }
            ExecutionStatus::Failed => JobState::Done {
                result: Outcome::Failed {
                    node: nodes
                        .iter()
                        .find(|node| {
                            matches!(
                                node.status,
                                aether_core::execution_store::NodeStatus::Failed
                            )
                        })
                        .map(|node| node.node_id.clone())
                        .unwrap_or_default(),
                    error: execution.error.unwrap_or_else(|| "workflow failed".into()),
                },
            },
        };
        Ok(Some(state))
    }
}
