# Durable Execution

`ExecutionStore` is the source of truth for workflow state. Each Aether workflow has local planner/node records and one or more invocation attempts. AgentVerse independently owns its remote A2A tasks, native sessions, checkpoints, and decision receipts. Aether links the two lifecycles through the persisted remote task and context IDs.

## Persisted attempt lifecycle

Before a request can be sent, Aether stores its selected Agent Card interface, credential reference, replay policy, complete outbound message, and message ID. It records whether delivery is prepared, possibly sent, accepted, uncertain, or terminal. A remote task ID is saved as soon as Aether receives it, and all later polling targets that saved endpoint even if registration refresh changes future capability resolution.

Node output and local completion are committed together. The scheduler launches dependents only after the upstream output is durable. On recovery Aether polls known remote task IDs, reconciles their current states, and continues with the persisted DAG.

## Human decisions

When a remote task requests input, Aether stores a gate scoped to the attempt and the remote request identity. A decision is checked against that gate and committed with its outbound A2A follow-up message in the durable outbox. Delivery uses the original task, endpoint, and context.

A lost decision reply does not create a second decision. Aether can replay the exact stored message only for an endpoint explicitly trusted to deduplicate the same message ID. Otherwise the ambiguous outbox remains available for operator reconciliation. A stale or expired gate cannot act on a later request.

## Storage

Aether's registry and execution databases use fresh versioned schemas. Incompatible or legacy stores are rejected before mutation; create fresh stores for this cutover. AgentVerse task and session stores are separate databases and must be durable when remote tasks need to survive service restarts.

## Related pages

- [A2A Wire Protocol and Transport](wire-protocol-transport.md)
- [Orchestration Core](orchestration-core.md)
- [Dashboard](dashboard.md)
