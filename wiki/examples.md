# Examples

Aether examples use registered Agent Cards and A2A 1.0 JSON-RPC. They do not construct process-oriented agent factories.

## AgentVerse pipeline

[`examples/agentverse-pipeline`](../examples/agentverse-pipeline) submits a small programmatic DAG. Configure analyst and writer Agent Card URLs, register them through the Aether registry API, and run the example with a prompt. The dashboard reads the same durable orchestrator state.

## Planner-driven workflow

[`examples/llm-planner`](../examples/llm-planner) runs a planner plus workers as separate AgentVerse services. The planner returns the application's DAG schema as JSON. Aether validates it, dispatches independent branches, and sends their outputs to a keyed fan-in node. One worker can request approval; Aether persists the gate and resumes the original AgentVerse task after the caller answers.

The integration test uses deterministic native AgentVerse strategies and temporary file-backed stores. It serves the real AgentVerse HTTP router on loopback, reconstructs Aether after the gate is parked, and checks that the original remote task and endpoint are retained and downstream effects happen once.
