//! MCP engine — bridges MCP tool calls to the aether Orchestrator.

use aether_core::orchestrator::Orchestrator;

use crate::job::JobStore;

#[derive(Clone)]
pub struct McpEngine {
    pub(crate) orchestrator: Orchestrator,
    pub(crate) jobs: JobStore,
}

impl McpEngine {
    pub fn new(orchestrator: Orchestrator) -> Self {
        let jobs = JobStore::new(orchestrator.execution_store().clone());
        Self { orchestrator, jobs }
    }

    /// Spawn the orchestrator run in the background; return the `workflow_id`
    /// immediately. The workflow row is durable before dispatch begins, and the
    /// same id keys its execution record and the client-facing poll handle.
    pub async fn submit_goal(
        &self,
        goal: serde_json::Value,
    ) -> Result<uuid::Uuid, aether_core::AetherError> {
        let id = uuid::Uuid::new_v4();
        self.orchestrator.accept_goal(id, goal).await?;
        let orchestrator = self.orchestrator.clone();
        tokio::spawn(async move {
            let _ = orchestrator.drive_accepted(id).await;
        });
        Ok(id)
    }

    pub async fn get_result(
        &self,
        id: uuid::Uuid,
    ) -> Result<Option<crate::job::JobState>, aether_core::AetherError> {
        self.jobs.get(&id).await
    }

    pub async fn list_capabilities(&self) -> Result<Vec<String>, aether_core::AetherError> {
        self.orchestrator.list_capabilities().await
    }

    pub async fn expire_gates(&self) -> Result<Vec<(String, String)>, aether_core::AetherError> {
        self.orchestrator.expire_gates().await
    }

    pub async fn recoverable(
        &self,
    ) -> Result<Vec<aether_core::ExecutionRecord>, aether_core::AetherError> {
        self.orchestrator.recoverable().await
    }

    pub async fn recover(&self, id: uuid::Uuid) -> aether_core::Outcome {
        self.orchestrator.recover(id).await
    }
}
