# agentverse-pipeline

A small programmatic Aether workflow using registered AgentVerse A2A services:

```text
analyst ──► writer
```

Start Aether's registry with a fresh database and loopback HTTP enabled, then configure the analyst and writer services so their Agent Cards advertise `analyze` and `write` skills. Set `ANALYST_CARD_URL` and `WRITER_CARD_URL` to their `/.well-known/agent-card.json` URLs. The example registers those cards through `POST /registry/agents`, submits a durable programmatic DAG, and starts the dashboard.

```bash
AETHER_REGISTRY_URL=http://127.0.0.1:7070 \
ANALYST_CARD_URL=http://127.0.0.1:8080/.well-known/agent-card.json \
WRITER_CARD_URL=http://127.0.0.1:8081/.well-known/agent-card.json \
cargo run -p example-agentverse-pipeline -- "Explain how Aether orchestrates agents."
```

Use `AETHER_DB_PATH`, `AETHER_EXEC_DB_PATH`, `AETHER_REGISTRY_TOKEN`, `AETHER_CREDENTIALS_JSON`, and `AETHER_DASHBOARD_PORT` to configure stores, registry authentication, destination credentials, and the dashboard. The registry process and this example must use the same registry database and approved-origin/loopback policy.
