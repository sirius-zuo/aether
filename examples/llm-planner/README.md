# llm-planner

A planner-driven Aether workflow using six AgentVerse A2A services. The planner returns the application's `DagSpec` JSON schema. Aether validates the DAG, runs its independent analyst branches, parks when the cost analyst requests approval, and sends the keyed results to the synthesizer.

## Start Aether

Start the registry with a fresh database and explicitly enable loopback HTTP for local services:

```bash
AETHER_DB_PATH=aether.db \
AETHER_ALLOW_LOOPBACK_HTTP=true \
AETHER_PORT=7070 \
cargo run -p aether-core --bin aether
```

The example submits card URLs through `POST /registry/agents` on this registry. Set `AETHER_REGISTRY_TOKEN` when the management API requires authentication. The registry stores only configured credential references; provide `AETHER_CREDENTIALS_JSON` to the planner driver if the AgentVerse services require bearer authentication.

## Start the agents and workflow

The agent processes require an OpenAI-compatible model endpoint. Each service has a separate durable SQLite session database and A2A task database under `AGENTVERSE_DB_DIR`.

```bash
MODEL_BASE_URL=http://localhost:9090/v1 \
AGENTVERSE_DB_DIR=./llm-planner-agent-data \
AETHER_REGISTRY_URL=http://127.0.0.1:7070 \
./run.sh "Should we migrate our API from REST to gRPC?"
```

`run.sh` starts the planner and five workers, waits for each Agent Card, and runs the driver. The `assess_cost` worker can request approval; the driver reports the workflow ID and leaves the gate available through the Aether dashboard/API. The example never fabricates a gate decision.

## Local deterministic integration proof

The E2E test serves the real AgentVerse A2A router on loopback with deterministic native strategies and on-disk temporary stores. It does not call a model provider:

```bash
cargo test -p example-llm-planner --test suspend_resume_e2e
```
