# Orchestration Core

Aether turns a goal and an application DAG into a durable workflow. `Orchestrator` resolves each planner or worker capability against registered Agent Cards, stores the validated DAG, and invokes each node using A2A 1.0 JSON-RPC. Ready independent nodes can run concurrently; a dependent node receives upstream results keyed by node ID.

## Main paths

- `aether-core/src/card_registry.rs` fetches cards, selects advertised skills, and snapshots the resolved interface and destination policy.
- `aether-core/src/a2a_client.rs` sends A2A messages and reads or cancels remote tasks.
- `aether-core/src/orchestrator.rs` accepts a goal, plans or activates a programmatic DAG, dispatches nodes, commits outputs, and recovers workflows.
- `aether-core/src/execution_store.rs` owns durable workflow, attempt, gate, and decision-outbox records.

## Planner workflow

A workflow is created in `planning` state before the planner receives a message. The planner's JSON data part is parsed into the application's `DagSpec`; graph and capability validation happen before worker dispatch. A validated DAG and its node records are committed together. Each attempt captures the selected interface, credential reference, replay policy, outbound message, and eventual remote task/context IDs.

Direct A2A message results complete an attempt. Asynchronous tasks are polled at their selected endpoint. A completed remote result is committed with local node completion before dependent nodes are scheduled. A failure or uncertain delivery is represented explicitly, so automatic fallback does not hide a possibly accepted side effect.

## Programmatic workflows

Callers can provide a `ProgrammaticWorkflow` containing a validated DAG and optional local edge predicates. The predicate sees committed upstream output and never crosses the A2A boundary. Recovery must re-supply the same programmatic workflow when local predicates are required.

## Related pages

- [A2A Wire Protocol and Transport](wire-protocol-transport.md)
- [Durable Execution](durable-execution.md)
- [Dashboard](dashboard.md)
- [MCP Server](mcp-server.md)
- [Examples](examples.md)
