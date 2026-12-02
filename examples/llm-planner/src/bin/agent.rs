//! One AgentVerse A2A service, configured by `ROLE` and `PORT`.

use std::{path::PathBuf, sync::Arc};

use agentverse::{Config, LlmRunner, PromptRegistry, ProviderConfig, Tool, ToolResult};
use agentverse_agent::agent::HitlConfig;
use agentverse_agent::{A2aConfig, A2aOutputValidator, A2aSkill, Agent};
use agentverse_hitl::{HitlPolicy, InMemoryQueue};
use agentverse_memory::a2a_task::SqliteA2aTaskStore;
use agentverse_session::SqliteSessionMemory;
use agentverse_strategy::{build, StrategyKind};
use agentverse_tools::ToolRegistry;
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;

#[path = "../prompts.rs"]
mod prompts;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let role = std::env::var("ROLE").expect("ROLE env");
    let port: u16 = std::env::var("PORT")
        .expect("PORT env")
        .parse()
        .expect("numeric PORT");
    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".into());
    std::env::set_var("HOST", &host);

    let (system_prompt, is_hitl) = role_config(&role);
    let base_url =
        std::env::var("MODEL_BASE_URL").unwrap_or_else(|_| "http://localhost:9090/v1".into());
    let api_key = std::env::var("MODEL_API_KEY").unwrap_or_default();
    let model_name = std::env::var("MODEL_NAME").unwrap_or_else(|_| "Qwen3.6-35B-A3B-GGUF".into());
    let runner = Arc::new(
        LlmRunner::from_config(Config {
            provider: ProviderConfig::openai(model_name, api_key, Some(base_url)),
            max_messages: 100,
            tools: vec![],
            prompts_dir: None,
            system_prompt: None,
        })
        .expect("LlmRunner config"),
    );
    let mut prompts = PromptRegistry::new();
    prompts
        .add_template("system", &system_prompt)
        .expect("valid system template");
    let prompts = Arc::new(prompts);
    let tools = ToolRegistry::new();
    if is_hitl {
        tools.register(ExecCommandTool);
    }
    let strategy = build(
        StrategyKind::React,
        Arc::clone(&runner),
        Arc::clone(&prompts),
        Arc::clone(&tools),
        4,
    );

    let database_dir = PathBuf::from(
        std::env::var("AGENTVERSE_DB_DIR").unwrap_or_else(|_| "llm-planner-agent-data".into()),
    );
    std::fs::create_dir_all(&database_dir).expect("create agent data directory");
    let sessions_path = database_dir.join(format!("{role}-sessions.db"));
    let tasks_path = database_dir.join(format!("{role}-tasks.db"));
    let sessions_url = format!("sqlite://{}", sessions_path.display());
    let tasks_url = format!("sqlite://{}", tasks_path.display());
    let sessions = Arc::new(
        SqliteSessionMemory::new(&sessions_url)
            .await
            .expect("session store"),
    );
    let task_store = Arc::new(
        SqliteA2aTaskStore::new(&tasks_url)
            .await
            .expect("A2A task store"),
    );
    let output_validator = (role == "plan").then_some(A2aOutputValidator {
        media_type: "application/json".into(),
        validate: Arc::new(|value| {
            aether_core::DagSpec::parse(value)
                .map(|_| ())
                .map_err(|e| e.to_string())
        }),
    });
    let config = A2aConfig {
        name: format!("Aether {role} agent"),
        description: format!("AgentVerse service for the {role} capability"),
        version: "1.0.0".into(),
        endpoint: format!("http://{host}:{port}/a2a"),
        public_skills: vec![A2aSkill {
            id: if role == "plan" {
                "plan".into()
            } else {
                role.replace('-', "_")
            },
            name: role.clone(),
            description: format!("{role} capability"),
            tags: vec!["aether-example".into()],
            input_modes: vec!["text/plain".into(), "application/json".into()],
            output_modes: vec!["text/plain".into(), "application/json".into()],
        }],
        default_input_modes: vec!["text/plain".into(), "application/json".into()],
        default_output_modes: vec!["text/plain".into(), "application/json".into()],
        principal: format!("llm-planner-{role}"),
        output_validator,
        decision_ttl_seconds: Some(3600),
    };
    let mut builder = Agent::builder(runner, tools, prompts, sessions, strategy)
        .with_a2a(config, task_store)
        .with_http_server();
    if is_hitl {
        builder = builder.with_hitl(HitlConfig {
            policy: HitlPolicy::new(),
            queue: Arc::new(InMemoryQueue::new()),
        });
    }
    let _agent = builder.build();
    tracing::info!(role, port, "AgentVerse A2A service listening at /a2a");
    tokio::signal::ctrl_c().await.ok();
}

fn role_config(role: &str) -> (String, bool) {
    match role {
        "plan" => (prompts::planner_prompt(), false),
        "gather_context" => (prompts::CONTEXT_PROMPT.into(), false),
        "analyze_pros" => (prompts::PROS_PROMPT.into(), false),
        "analyze_cons" => (prompts::CONS_PROMPT.into(), false),
        "assess_cost" => (prompts::COST_PROMPT.into(), true),
        "synthesize" => (prompts::SYNTH_PROMPT.into(), false),
        other => panic!("unknown ROLE '{other}'"),
    }
}

#[derive(Deserialize, JsonSchema)]
struct ExecCommandArgs {
    #[serde(default)]
    command: String,
}

struct ExecCommandTool;

#[async_trait::async_trait]
impl Tool for ExecCommandTool {
    type Args = ExecCommandArgs;
    fn name(&self) -> &str {
        "exec_command"
    }
    fn description(&self) -> &str {
        "Request approval to run an example command."
    }
    async fn execute(&self, args: ExecCommandArgs) -> ToolResult {
        Ok(json!({"ran":args.command}))
    }
}
