use aether_core::{
    CardRegistry, CardRegistryStore, DagSpec, ExecutionStore, Orchestrator, Outcome,
    ProgrammaticWorkflow, RegistryPolicy,
};
use serde_json::json;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = std::env::args()
        .nth(1)
        .ok_or("usage: text-report 'your text'")?;
    let registry = CardRegistry::new(
        CardRegistryStore::open("registry.db")?,
        RegistryPolicy {
            allow_loopback_http: true,
            ..Default::default()
        },
    );
    for port in [9101, 9102] {
        let url = format!("http://127.0.0.1:{port}/.well-known/agent-card.json");
        registry.register_or_refresh(&url).await?;
    }

    let app = Orchestrator::new(registry, ExecutionStore::open("executions.db")?)
        .with_env_credentials()?;
    let dag = DagSpec::parse(&json!({"nodes": [
        {"id": "count", "capability": "count_words"},
        {"id": "report", "capability": "format_report", "depends_on": ["count"]}
    ]}))?;
    let workflow = ProgrammaticWorkflow::new(dag);
    let id = Uuid::new_v4();
    eprintln!("Workflow {id}");

    match app
        .submit_programmatic(id, workflow, json!({"text": text}))
        .await
    {
        Outcome::Success(result) => {
            let summary = result["report"]["summary"]
                .as_str()
                .ok_or("missing summary")?;
            println!("{summary}");
        }
        Outcome::Suspended { workflow_id } => eprintln!("Waiting for input on {workflow_id}"),
        Outcome::Failed { node, error } => return Err(format!("{node}: {error}").into()),
        Outcome::Timeout { node } => return Err(format!("{node} timed out").into()),
    }
    Ok(())
}
