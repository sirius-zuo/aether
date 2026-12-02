pub mod a2a_client;
pub mod acp_adapter;

pub mod card_registry;
pub mod dag;
pub mod error;
pub mod execution_store;
pub mod health_poller;
pub mod orchestrator;
pub mod registry_server;
pub mod resume;
pub mod workflow;

pub use a2a_client::{
    A2aClient, A2aError, AgentCard, AgentInterface, AgentSkill, Artifact, Message, NodeOutput,
    NodeValue, Part, ResolvedAgent, SendMessageRequest, SendOutcome, Task, TaskState, TaskStatus,
};
pub use card_registry::{
    CardRegistry, DestinationConfig, Registration, RegistryPolicy,
    RegistryStore as CardRegistryStore, ResolvedInterface,
};
pub use dag::{DagNode, DagSpec};
pub use error::{AetherError, Outcome};
pub use execution_store::{
    AttemptOwner, AttemptScope, DeliveryState, ExecutionAttempt, ExecutionNodeRecord,
    ExecutionRecord, ExecutionStatus, ExecutionStore, NodeStatus,
};
pub use orchestrator::{NodeExecutionPolicy, Orchestrator};
pub use resume::{
    GateDecision, GateDecisionInput, GateIdentity, GateKey, GateOption, GateRecord, GateRequest,
    GateState, LocalDecision, OutboxState,
};
pub use workflow::ProgrammaticWorkflow;

/// Test-only: a process-unique temp-file path for a SQLite store. Real files
/// (never `:memory:`) so recovery tests can drop and reopen the same DB.
#[cfg(test)]
pub(crate) fn temp_db_path(prefix: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("{prefix}-{}-{n}.db", std::process::id()))
}
