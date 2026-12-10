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

## Registering an existing ACP agent

The registry can expose an externally owned ACP instance as an ordinary authenticated A2A target. The deployment supplies a dedicated WebSocket address for each instance. The owner forwards UTF-8 JSON-RPC text frames to and from that instance's ACP stream and grants Aether exclusive access before ACP initialization. Use WSS in deployment or loopback WS for local tests. Stock `codex-acp` speaks stdio. Its owner can use the forwarder in `aether-core/tests/support/live_codex.rs` as a reference.

Set `AETHER_REGISTRY_TOKEN` to the management bearer and `AETHER_CREDENTIALS_JSON` to the deployment's reference-to-bearer map. The attachment and workflow references must resolve to distinct credentials, separate from the management bearer. Supply the workflow references to the Aether workflow, dashboard, and MCP processes that use the generated endpoint. Keep credentials for prior endpoint URLs available while their tasks can still be recovered.

Set `AETHER_ACP_ADAPTER_JSON` on the registry process. Its public origin must be reachable from the registry itself for card validation and from A2A clients for dispatch. Add HTTPS origins to `AETHER_ALLOWED_CARD_ORIGINS`. For local testing you can enable `AETHER_ALLOW_LOOPBACK_HTTP=true` and use the following catalog.

```json
{
  "public_origin": "http://127.0.0.1:7070",
  "management_principal": "review-deployment",
  "attachments": {
    "codex-review-a": {
      "url": "ws://127.0.0.1:9711/acp",
      "attachment_credential_ref": "review-agent-channel",
      "a2a_credential_ref": "review-workflow",
      "workspace_ref": "review-workspace-a",
      "defaults": {"cwd": "/absolute/path/on/agent", "mcp_servers": []},
      "skills": [{"id": "review", "name": "Code review", "description": "Review a change"}],
      "permission_timeout_secs": 300
    }
  }
}
```

The optional permission timeout starts when the question becomes visible. The adapter closes expired permissions and asks the agent to stop the original turn. Aether records the deadline with the ordinary approval request.

Start the registry as above, then register the running instance with a unique workflow-facing name.

```bash
curl -fsS http://127.0.0.1:7070/registry/acp-instances \
  -H "Authorization: Bearer $AETHER_REGISTRY_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"instance_key":"review-a","name":"Codex review A","attachment_ref":"codex-review-a"}'
```

A Rust owner app can submit the same fields with `RegisterInstance::send`. The response provides `binding_id`, `registration_id`, `card_url`, and `endpoint`. Resolve the name or skill as for any registered A2A agent. Use a single attempt with no fallback for a review that can change files.

An attachment loss disables discovery and fails affected tasks with retained partial results. Existing task IDs stay readable on their original endpoints. Register a fresh attachment to get a new endpoint. If an interrupted turn could still have side effects, inspect the workspace and confirm that it is safe before clearing the hold.

```bash
curl -fsS http://127.0.0.1:7070/registry/acp-instances/clear-workspace-hold \
  -H "Authorization: Bearer $AETHER_REGISTRY_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"workspace_ref":"review-workspace-a"}'
```

Deregister through `DELETE /registry/agents/<registration_id>`. This retires discovery and fresh submissions while accepted task operations remain available on the pinned endpoint. The operator retains ownership of the agent process.

### Verify with real Codex

The opt-in integration tests run on Unix with `codex-acp` 2.12.1 and its matching native Codex binary. For example, on Apple Silicon with Node.js installed:

```bash
npm install --prefix /tmp/aether-codex-fixture --ignore-scripts @agentclientprotocol/codex-acp@2.12.1
export AETHER_LIVE_CODEX_ACP_BIN=/tmp/aether-codex-fixture/node_modules/.bin/codex-acp
export AETHER_LIVE_CODEX_BIN=/tmp/aether-codex-fixture/node_modules/@openai/codex-darwin-arm64/vendor/aarch64-apple-darwin/bin/codex
cargo test -p aether-core --test acp_workflow live_codex_ -- --ignored --nocapture
```

On other Unix platforms, set `AETHER_LIVE_CODEX_BIN` to the corresponding native package binary. The test owner provisions isolated workspaces and a loopback scripted Responses provider, starts real Codex processes, and exposes their ACP stdio through authenticated WebSockets before registration. This setup needs no external model credential. The review instruction asks for a boundary check in `demo.txt`. The scripted model proposes writing `review-note.txt`, which causes the real App Server in read-only mode to request approval.

The mixed DAG case registers `peer-a` by a manual JSON request and `peer-b` through the Rust client. Its trace prints both ACP versions, A's two session IDs, continuation on the first session, the A2A task and request IDs, and the one downstream handoff. The fault case prints the original task and request IDs, the App Server exit response, the attachment state, and the final failed task. It stops only the fixture's App Server child, checks rejection of the late answer, reconciles the gate and verifies zero downstream handoffs.

## Examples

Build a two-step application with a Rust caller and custom Python workers in the [application development guide](APPLICATION_DEVELOPMENT.md).

- [`examples/word-count`](examples/word-count/README.md): run the guide’s word-count application with a Rust caller and two local Python workers.
- [`examples/agentverse-pipeline`](examples/agentverse-pipeline): submit a programmatic two-node workflow to registered A2A agents.
- [`examples/llm-planner`](examples/llm-planner): planner-driven fan-out/fan-in with AgentVerse agents and a durable approval gate.

The pipeline and planner examples require the sibling AgentVerse checkout at `../agentverse` for path dependencies. See their READMEs for configuration.

## Development

```bash
cargo test -p aether-core
cargo test -p aether-dashboard
cargo test -p aether-mcp
cargo test -p example-llm-planner --test suspend_resume_e2e
```

The cross-repository E2E uses deterministic native AgentVerse strategies and loopback HTTP services; it does not call a model provider. See [DEVELOPMENT.md](DEVELOPMENT.md), [the wire protocol guide](wiki/wire-protocol-transport.md), and [durable execution](wiki/durable-execution.md).
