# Aether development guide

## Architecture

Aether has four runtime surfaces:

- `aether-core` owns Agent Card registration, A2A 1.0 client calls, workflow planning, durable attempts, gates, and recovery.
- `aether-dashboard` exposes workflow status and human gate decisions from the durable store.
- `aether-mcp` accepts and looks up workflow requests through MCP.
- `examples/` contains caller and agent integrations.

Agent communication uses A2A JSON-RPC over HTTP. Agent Cards advertise interface URLs and skills; Aether resolves a capability to a registered skill and stores the selected endpoint and credential reference with each attempt. Management APIs are distinct from the A2A agent endpoint.

## Local setup

The example crates use a sibling AgentVerse checkout at `../agentverse`. AgentVerse's service advertises `GET /.well-known/agent-card.json` and accepts A2A 1.0 JSON-RPC at `POST /a2a`.

For local loopback development, start the registry with fresh SQLite storage:

```bash
AETHER_DB_PATH=aether.db AETHER_ALLOW_LOOPBACK_HTTP=true cargo run -p aether-core --bin aether
```

Register a card with `POST /registry/agents` and JSON body `{"card_url":"http://127.0.0.1:<port>/.well-known/agent-card.json"}`. Do not reuse stores from the retired wire contract; create fresh registry and execution stores.

## Durable workflow model

A workflow is accepted before its planner request is sent. Planner output is validated and stored before any worker is dispatched. A node attempt records the selected card interface, outbound message, remote task and context IDs, last observed remote state, and result independently from the local workflow/node state.

Ready nodes can run independently. Their results are keyed by node ID when sent as fan-in input. A remote `input-required` task becomes a durable Aether gate. The dashboard or caller answers using the persisted gate key and typed decision input. Recovery reloads the workflow and reconciles every known remote task through its original endpoint, even if the current registry selection changes.

Automatic retry is limited to a proven pre-send failure or a confirmed remote failure. Ambiguous delivery is visible for operator reconciliation unless the exact registered endpoint has explicitly opted into same-message-ID replay. Credentials are configured by reference; token values remain in the process environment.

## Useful commands

```bash
cargo test -p aether-core --test a2a_client
cargo test -p aether-core --test card_registry
cargo test -p aether-core --test attempt_store
cargo test -p aether-core --test orchestrator a2a_
cargo test -p aether-dashboard --test server_test a2a_
cargo test -p aether-mcp --test engine a2a_
cargo test -p example-llm-planner --test suspend_resume_e2e
```

See [`wiki/wire-protocol-transport.md`](wiki/wire-protocol-transport.md), [`wiki/durable-execution.md`](wiki/durable-execution.md), and [`wiki/examples.md`](wiki/examples.md) for details.
