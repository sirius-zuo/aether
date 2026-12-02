# Aether

Aether accepts goals, plans or receives a DAG, and durably dispatches its nodes to agents registered by Agent Card URL. Agent communication uses the A2A 1.0 JSON-RPC HTTP binding. The registry, workflow API, dashboard, and MCP server are separate Aether management surfaces.

## Runtime overview

1. An operator registers `/.well-known/agent-card.json` through the registry API.
2. A caller submits a goal to the durable `Orchestrator`; it invokes a planner or accepts a programmatic DAG.
3. Aether resolves each capability against registered card skills, sends typed A2A messages, and records remote task IDs and local node state separately.
4. Aether polls remote tasks, commits node outputs, and runs ready dependents. Human input is represented by a durable local gate and answered against the original remote task.

Aether does not require a particular agent implementation. AgentVerse's HTTP service is one A2A 1.0 implementation.

## Running the registry

```bash
AETHER_DB_PATH=aether.db \
AETHER_ALLOW_LOOPBACK_HTTP=true \
AETHER_PORT=7070 \
cargo run -p aether-core --bin aether
```

Register an agent using the operator API:

```bash
curl -X POST http://127.0.0.1:7070/registry/agents \
  -H 'content-type: application/json' \
  -d '{"card_url":"http://127.0.0.1:9101/.well-known/agent-card.json"}'
```

For non-loopback deployments, configure approved HTTPS origins and destination credentials using `AETHER_ALLOWED_CARD_ORIGINS`, `AETHER_DESTINATION_CONFIG_JSON`, and `AETHER_CREDENTIALS_JSON`. Replay of an ambiguous send is disabled unless the operator explicitly enables same-message-ID replay for that exact interface.

## Examples

- [`examples/agentverse-pipeline`](examples/agentverse-pipeline): submit a programmatic two-node workflow to registered A2A agents.
- [`examples/llm-planner`](examples/llm-planner): planner-driven fan-out/fan-in with AgentVerse agents and a durable approval gate.

Both examples require the sibling AgentVerse checkout at `../agentverse` for path dependencies. See their READMEs for configuration.

## Development

```bash
cargo test -p aether-core
cargo test -p aether-dashboard
cargo test -p aether-mcp
cargo test -p example-llm-planner --test suspend_resume_e2e
```

The cross-repository E2E uses deterministic native AgentVerse strategies and loopback HTTP services; it does not call a model provider. See [DEVELOPMENT.md](DEVELOPMENT.md), [the wire protocol guide](wiki/wire-protocol-transport.md), and [durable execution](wiki/durable-execution.md).
