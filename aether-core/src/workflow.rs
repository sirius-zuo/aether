//! In-process workflow conditions applied to local A2A node outputs.
use crate::DagSpec;
use serde_json::Value;
use std::sync::Arc;

type Predicate = Arc<dyn Fn(&Value) -> bool + Send + Sync>;

#[derive(Clone)]
struct ConditionalEdge {
    from: String,
    to: String,
    predicate: Predicate,
}

/// Programmatic policy layered over a serializable DAG. Conditions never cross
/// the A2A boundary and must be supplied again when resuming after restart.
#[derive(Clone)]
pub struct ProgrammaticWorkflow {
    pub dag: DagSpec,
    conditional_edges: Vec<ConditionalEdge>,
}

impl ProgrammaticWorkflow {
    pub fn new(dag: DagSpec) -> Self {
        Self {
            dag,
            conditional_edges: Vec::new(),
        }
    }

    pub fn conditional<F>(
        mut self,
        from: impl Into<String>,
        to: impl Into<String>,
        predicate: F,
    ) -> Self
    where
        F: Fn(&Value) -> bool + Send + Sync + 'static,
    {
        self.conditional_edges.push(ConditionalEdge {
            from: from.into(),
            to: to.into(),
            predicate: Arc::new(predicate),
        });
        self
    }

    pub fn edge_enabled(&self, from: &str, to: &str, output: &Value) -> bool {
        self.conditional_edges
            .iter()
            .find(|edge| edge.from == from && edge.to == to)
            .map(|edge| (edge.predicate)(output))
            .unwrap_or(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn conditional_edge_reads_the_local_upstream_output() {
        let dag = crate::DagSpec::parse(&json!({"nodes":[
            {"id":"router","capability":"route","depends_on":[]},
            {"id":"yes","capability":"yes","depends_on":["router"]}
        ]}))
        .unwrap();
        let workflow = ProgrammaticWorkflow::new(dag)
            .conditional("router", "yes", |value| value["route"] == "yes");
        assert!(workflow.edge_enabled("router", "yes", &json!({"route":"yes"})));
        assert!(!workflow.edge_enabled("router", "yes", &json!({"route":"no"})));
    }
}
