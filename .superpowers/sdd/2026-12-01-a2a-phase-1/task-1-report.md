# Task 1 report · Aether A2A client

## Result

Implemented an A2A 1.0 JSON-RPC client in `aether-core/src/a2a_client.rs` and exported its client and wire types from `aether-core/src/lib.rs`. The client fetches a card and selects the first advertised 1.x JSON-RPC interface, sends `SendMessage` with `returnImmediately: true`, polls with `GetTask`, and requests cancellation with `CancelTask`.

The typed wire model uses camelCase fields, ProtoJSON role and task-state enum names, and A2A 1.0 Part fields (`text`, `raw`, `url`, or `data`, with `filename` and `mediaType`). `Task::node_output` returns a native text/data/file value for a one-part artifact and preserves the full ordered artifact list for multipart output. The resolved card/interface is serializable and contains no credential values. Bearer credentials can be configured against a specific origin and are attached only to requests to that origin.

Send failures are classified as `Rejected`, `PreSend`, and `DeliveryUnknown`; malformed or mismatched JSON-RPC responses are `Protocol` errors. JSON-RPC error objects are decoded even on HTTP success. Response IDs are checked before results are consumed.

## Evidence

`cargo test -p aether-core --test a2a_client` — passed, 10 tests. The independent loopback fixture covers:

- `A2A-Version: 1.0`, `SendMessage`, camelCase field encoding, `returnImmediately`, generated message ID, and absence of first-send task/context IDs.
- Follow-up task/context IDs, `GetTask` and `CancelTask` method arguments, and both `result.message` and `result.task` decoding.
- Native text and keyed JSON output, ordered multiple artifacts, MIME types, and top-level URL file references.
- Compatible interface selection from an Agent Card, unsupported binding rejection, scoped bearer credentials, JSON-RPC error rejection, response-ID mismatch, refused connection (`PreSend`), and connection loss after the full request arrives (`DeliveryUnknown`).

The target command first needed dependency downloads because the sandbox had no DNS access to crates.io. After the approved network escalation, all requested fixture tests ran locally and passed.

## Standards cross-check

The v1.0 contract was checked against the [A2A v1.0 specification](https://a2a-protocol.org/v1.0.0/specification/). In particular, JSON uses camelCase names; role and task-state enums use their `ROLE_*` and `TASK_STATE_*` ProtoJSON names; and file data is represented on Part itself (`raw` or `url`) rather than by the older nested `file` shape.

## Downstream interface

Public imports are available at `aether_core::a2a_client::*` and re-exported at crate root. Main API:

- `A2aClient::{fetch_card,send_message,get_task,cancel_task}`
- `ResolvedAgent { card, interface }` and serializable `AgentInterface`
- `SendMessageRequest::new` / `SendMessageRequest::follow_up`
- `SendOutcome::{Message,Task}`, `A2aError`, `TaskState`
- `NodeOutput::{Single(NodeValue),Artifacts(Vec<Artifact>)}`

Follow-up `taskId` and `contextId` live on the `Message`, matching the wire shape. Credential material remains held by the client and is not part of `ResolvedAgent` serialization.

## Scope note

Concurrent edits were visible in `execution_store.rs`, `orchestrator.rs`, `registry_store.rs`, `resume.rs`, and `supervisor.rs`; they are outside Task 1 and were not included in this change. No production dispatcher or browser execution was implemented here.
