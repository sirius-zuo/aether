use aether_core::orchestrator::Orchestrator;
use std::sync::Arc;
use tokio::sync::broadcast;

pub struct AppState {
    pub orchestrator: Arc<Orchestrator>,
    pub(crate) updates: broadcast::Sender<String>,
}

impl AppState {
    pub fn new(orchestrator: Orchestrator) -> Arc<Self> {
        let (updates, _) = broadcast::channel(64);
        Arc::new(Self {
            orchestrator: Arc::new(orchestrator),
            updates,
        })
    }
}
