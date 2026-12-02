# A2A-to-ACP translation in Aether

**Phase 2 · Design complete, awaiting approval · December 2, 2026**

A workflow author should be able to assign a node to Codex by name, pass it the previous node’s output, answer a permission request in Aether, and use its result in the next node. The workflow author should use the same DAG and approval model they use with an A2A agent today. The translation belongs to Aether. AgentVerse participates as an ordinary A2A peer whenever a workflow selects it.

## Registration and instance identity

**Agreed scope.** Register an existing ACP instance. The adapter may open new ACP sessions on that instance. An instance is the agent identified by the registration and reached through its binding. Two independent contexts on instance A receive two distinct ACP session IDs from A. The app running A owns its internal execution and process model. Aether dispatches through a regular A2A endpoint for the entire lifetime of every task. AgentVerse needs no changes.

```mermaid
flowchart LR
    O["Operator or app"] -->|"Register existing ACP instance"| B["Aether adapter"]
    B -->|"Generated Agent Card URL"| R["Regular A2A registry"]
    R -->|"Resolve name or skill"| W["Aether workflow engine"]
    W -->|"A2A JSON-RPC"| E["Adapter endpoint for instance A"]
    E <-->|"Bound ACP connection"| C["Existing codex-acp A"]
    C <-->|"Codex App Server protocol"| S["Codex App Server A"]
```

1. An authorized operator or deployment app submits an instance identity and a reference to a bidirectional channel for that instance. The adapter validates the caller and attaches through the deployment’s supported transport. Negotiate ACP version and capabilities on a fresh client connection. Live session traffic requires an unambiguous owner for ACP requests and callbacks. A PID, executable name or reusable launch command is insufficient. Stock `codex-acp` uses stdio, so the app owning those pipes must provide a usable channel or handoff. A network transport is suitable only when it reaches the named instance; some SDK servers create a new agent per connection. [ACP transports](https://agentclientprotocol.com/protocol/v1/transports) · [Python SDK web transports](https://agentclientprotocol.github.io/python-sdk/web-transport/) · [Codex ACP](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/README.md)
2. The adapter allocates a stable binding ID scoped to the registering principal and instance. It publishes a fetchable Agent Card and A2A 1.0 JSON-RPC route for that ID on Aether’s existing HTTP service. For example, Codex A and Codex B receive different card and endpoint URLs even if they have identical skills. Require distinct workflow-facing names when instances must be individually selectable by name, since Aether resolves a pinned agent by its card name. The card advertises the adapter’s URL, supported media types, and authentication. The proposed Codex profile can advertise a general coding skill and allow an app to supply more specific descriptions. The ACP handshake describes protocol features. It cannot attest that a deployment offers a workflow skill such as code review. [A2A Serve card builder](https://github.com/a2aproject/a2a-serve/blob/v0.1.0/internal/agentcard/agentcard.go#L83-L99)
3. Pass the generated URL to the normal register-or-refresh path. Publish eligibility only after the instance binding, card and route are usable. If validation fails, leave no selectable entry. A retry against a healthy attachment reuses its binding. Replacing an instance or registering again after attachment loss creates a new binding generation. The workflow engine and dashboard use the registered card and the ordinary A2A client. The registry HTTP service is a proposed host for the routes and already has a listener; no additional service deployment is required. [Registry host](../../../aether-core/src/bin/aether.rs) · [Card registration](../../../aether-core/src/card_registry.rs)
4. Card refresh must reflect ACP availability. Aether’s existing poller refreshes cards and a successful refresh restores eligibility. For a disconnected instance, reject new submissions immediately and fail card refresh for the lost binding. Existing task reads use their pinned A2A endpoint and remain available from stored state. [Aether health polling](../../../aether-core/src/health_poller.rs)

### Proposed registration interface and Codex attachment

Expose an adapter management operation, illustrated as `POST /registry/acp-instances`, for both manual and app-driven registration. It accepts an owner-scoped instance key, a workflow-facing name and a reference to the instance’s attachment. A connection reference resolves to its transport address, credential reference and agent-side session defaults. Optional advertised skills describe the work offered by that deployment. The existing native A2A registration continues to accept a card URL.

```json
{"instance_key":"payments-reviewer-01","name":"Payments Codex","attachment_ref":"payments-reviewer-channel"}
```

On success, return the ordinary A2A registration ID, card URL and JSON-RPC endpoint. For example, binding `b17` could publish `/adapted/b17/agent-card.json` and `/adapted/b17/a2a`. Aether’s management caller must be authorized to use the attachment; task callers authenticate to the generated endpoint with its advertised scheme. The underlying ACP address and credentials stay out of the card. If registration or card validation fails midway, a retry reconciles the pending binding and either completes the same registration or releases it. Only active bindings accept new tasks. Repeat registration while the binding is live is idempotent for the same owner, instance key and attachment; conflicting attempts to reuse that key are rejected.

**Reference attachment for Codex.** As a proposed initial transport, the owning app can expose an authenticated per-instance WebSocket carrying ACP JSON-RPC text frames. It forwards bidirectional traffic exclusively to the already-running `codex-acp` instance. Aether connects as the ACP client and performs `initialize` before issuing `session/new`. The host must offer a connection on which a fresh ACP client can initialize; an already-initialized stream owned by another client cannot simply be shared. This transport is an explicit agreement with the host. Stock Codex supplies stdio; an operator registering it manually needs a suitable attachment supplied by its host. The deployment does not have to expose Codex itself as an A2A server. [ACP custom transports](https://agentclientprotocol.com/protocol/v1/transports) · [ACP SDK WebSocket framing](https://agentclientprotocol.github.io/python-sdk/web-transport/)

**Disconnect policy for the first implementation.** A live binding identifies the instance through its dedicated attachment. On losing that attachment, close its live callbacks, disable fresh work and continue serving stored task state at the original URL. Require explicit registration for a new attachment and allocate a fresh binding generation and endpoint. Remove the old generation from name and skill selection before making the replacement eligible, independently of the health-poller threshold. Preserve prior tasks under their original binding. A saved context can use session loading only through its original live binding; a new generation starts with fresh contexts. This works even when an endpoint address is reused and ACP offers no way to prove continuity. Handle continuity by new registration; automatic reconnection is outside this release.

## Task and session contract

| Identity | Meaning |
|---|---|
| Workflow, node and attempt | Aether owns scheduling, dependencies, retries and output commits. An attempt stores the resolved target and the task and context IDs returned on acceptance. |
| A2A context | The translator maps one caller-scoped context on a target to one ACP session. A fresh context creates a session. An explicit existing context can start a later task in that session. If the session is gone and the peer cannot load it, return a continuity error. The caller can explicitly start a fresh context. |
| A2A task | One accepted initial message drives one ACP prompt turn. A permission reply on that task settles a callback inside the original turn. A later independent prompt gets a new task ID. |
| Permission request | A unique durable request ID maps to the exact live ACP callback and its offered option IDs. The callback itself exists only while its connection is live. |

**Accept and run.** Resolve a configured target once per attempt. In one transaction record the initial message receipt and task before dispatch, and return the task ID and context ID promptly to Aether. Persist the dispatch claim before issuing the ACP prompt. Persist each confirmed session ID together with its context and binding before sending the first prompt. If session creation has an ambiguous outcome, fail the attempt and preserve the diagnostic. Use one active turn per ACP session. Reject a new prompt for a busy session while continuing to accept its approvals and cancellations. Multiple contexts may proceed independently subject to the deployment’s workspace policy. Scope lookups by caller and target. A repeated message ID with identical content resolves to the same task. Reject reuse with different content.

**Translate data.** For the Codex example, accept `text/plain` and `application/json` input. Preserve the order of parts and serialize structured inputs as JSON for the ACP prompt. Keep tool progress separate from the result. Persist the final agent response as a text artifact before marking the task completed. An A2A downstream worker can consume that text directly. A diff can be returned as content when the agent produces one. A path in a status update does not transfer a file or grant a downstream worker access to the checkout. [Aether dispatch and output handling](2026-12-01-a2a-orchestration-design.md#dispatch-data-and-state)

## Human approval, cancellation and completion

**Approval state at the A2A boundary.** For both native and adapted agents, the A2A endpoint owns the task. It reports `INPUT_REQUIRED` while it can accept an answer to the specific open request. Aether parks the node and checks the request again before forwarding the decision.

| What happens while an approval is open | What Aether observes on reconciliation |
|---|---|
| Aether cannot reach the A2A endpoint | The remote outcome is unknown. A transport error alone leaves Aether without evidence to mark the remote task failed. When the endpoint is reachable again, Aether queries the same task ID. |
| The adapter is reachable but permanently loses the ACP callback | The adapter atomically closes the pending request and records `FAILED`, even if nobody is polling. `GetTask` returns that terminal state and the adapter rejects a late answer. Aether closes its local approval when it reconciles the failure, as it would for a native A2A agent. |

1. Codex proposes editing a file and `codex-acp` issues `session/request_permission`. Persist the action summary, offered choices, request ID and task state together. Publish `INPUT_REQUIRED` through Aether’s existing `approval.request` data convention. Repeated task reads return the same question. If multiple callbacks are pending, expose one at a time and retain the others with distinct IDs.
2. Aether parks the node. Its dashboard displays the action and the choices actually offered, including their scope. A human decision travels as an `approval.response` addressing the existing task, context, request ID and exact selected option ID. Plain text cannot authorize a typed permission.
3. The translator validates ownership, current request and option. It claims the decision and records the message receipt atomically before replying on the original callback. Replaying a recorded decision cannot authorize a new operation. Reject a stale or conflicting answer. A denial settles that permission; the agent may still complete the task another way.
4. On `end_turn`, commit artifacts and terminal task state together. Aether may then commit the node output and advance the DAG. On cancellation, close unresolved permissions with the ACP cancelled outcome and issue `session/cancel`. Report `CANCELED` once the prompt confirms it. A timeout or connection loss while stopping is recorded with the last known outcome and possible partial effects. An operator-configured gate deadline uses Aether’s existing expiry policy. [Phase 1 approval format](2026-12-01-a2a-orchestration-design.md#human-in-the-loop) · [ACP permission semantics](https://agentclientprotocol.com/protocol/v1/tool-calls) · [ACP cancellation](https://agentclientprotocol.com/protocol/v1/prompt-turn#cancellation)

## Persistence and restart behavior

Keep the translated task records logically separate from workflow attempts, even when both use Aether’s database. Persist the caller and target, context/session association, task state and diagnostics, artifacts, current approval and choices, decision status, and message receipts. Pin the target configuration identity for an in-flight task. Runtime callbacks and ACP request handles remain in memory. Receipts must survive at least as long as their tasks are addressable.

**Live owner.** The Aether process hosting the adapter’s HTTP routes owns the ACP connection. Dashboard and MCP callers send all task operations through the pinned A2A endpoint, including decisions submitted after a restart. Only the connection owner can deliver a permission response. Persist owner generation and task transitions so recovery cannot race old callbacks. A dashboard restart leaves a live owner’s tasks intact. Loss of the adapter process invalidates live callbacks even when the external ACP instance survives.

| Event | Required behavior |
|---|---|
| Dashboard reconnects while the translation process and agent remain alive | Reload the open gate. The human can answer the original question. |
| Process owning the ACP connection restarts | Reconcile interrupted tasks before accepting new turns on their sessions. In the first version, fail any dispatched turn whose live callback or final outcome was lost, close its gate, retain artifacts, and record possible partial effects. Fail an accepted, undispatched task if its pinned attachment was lost, recording that the prompt was never sent. |
| The ACP peer reports a failed turn (including an App Server failure), or the attachment closes mid-turn | Mark the task failed and invalidate pending replies even when nobody is polling. The workspace may already contain changes. Session loading can recover history for a future turn when advertised. Codex documents that open permissions are cancelled on App Server death. |
| A decision was claimed but delivery to ACP is uncertain | Record the uncertainty and suppress automatic redelivery. Use the recorded receipt to distinguish a previous answer from a new question. If an old turn could still be mutating the workspace, hold further writes there until the deployment establishes that it is safe. |
| Aether loses the acknowledgment for question 1 and question 2 is now open | The current outbox checks the visible question first and can stop with a reconciliation error. The safe first-version result is explicit uncertainty and an untouched question 2. Transparent recovery in this race would require receipt-aware Aether reconciliation. |

Use one attempt and disable fallback for a mutation-capable Codex node by default in the example. A failed turn can have side effects. Starting another turn after inspecting those effects is a separate operator decision. [Aether decision reconciliation](../../../aether-core/src/orchestrator.rs) · [Codex App Server recovery](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/readme-dev.md#app-server-recovery)

After loss of an active connection or a cancellation timeout, record the task as failed with uncertain effects and hold further mutation-capable turns for that target/workspace unless termination was confirmed. Record the hold independently of task status. The deployment may clear the hold after confirming that new work is safe. A fresh registration alone is insufficient evidence that an earlier turn stopped. Clearing a hold cannot reopen the task or authorize a prior permission.

## Lifecycle behavior at the A2A endpoint

| Aether operation or observation | Adapter responsibility |
|---|---|
| First `SendMessage` without a context | Reserve the task and receipt, return promptly for `returnImmediately`, then issue `session/new` and `session/prompt` on the bound instance. Use the attachment’s agent-side absolute working directory and MCP server list (empty by default) for session setup. Give a second independent context its own session on that same instance. |
| New task in a known context | Use its existing session. Serialize turns per session. A reply to an open approval addresses the original task and callback. Scope task and context access to the authenticated principal and binding. |
| `GetTask` while working | Materialize ACP `session/update` events into a durable A2A task snapshot. Reads report progress and accumulated artifacts without issuing another prompt. Aether polls. Only advertise optional streaming or push delivery when implemented. Caller-scoped `ListTasks` reads these same records. |
| Permission, clarification or authentication | Map a real ACP permission callback to a typed gate. A model ending a normal turn with a question is an ordinary reply. Use a clarification gate only when the protocol or an explicitly supported extension supplies a resumable question. An A2A credential failure is an authentication error; if the ACP peer requires login, report the credential condition without presenting it as tool approval. |
| Filesystem and terminal callbacks | Negotiate only client capabilities the deployment can honor in the agent’s workspace. In particular, an agent-side path does not imply read/write access on the Aether host. Unsupported operations receive a protocol error; the agent determines whether it can continue. |
| ACP turn ends | On `end_turn`, commit the response artifact with `COMPLETED`. A confirmed `cancelled` maps to `CANCELED`. For a refusal, resource limit, or execution failure, propose `FAILED` with the specific stop reason and any partial output. A tool failure by itself need not terminate the turn. Only a completed task advances the DAG. |
| Duplicate, late, or crossed messages | Deduplicate by caller, binding and message ID. Match decisions by task, context and request ID. If cancellation wins before dispatch, atomically mark the task cancelled and suppress the prompt. A terminal task returns the A2A not-cancelable outcome. For a dispatched prompt, route `CancelTask` only to the task’s active session turn and fence its terminal transition so a late cancellation cannot stop the next task on that session. |
| Deregistration and cleanup | Retire the binding before removing it from discovery. Reject fresh submissions at its pinned endpoint, including new turns in old contexts. Honor existing message receipts. Fence concurrent refreshes so they cannot re-enable retirement. Retain the pinned endpoint for reads, decisions and cancellation of accepted tasks until they settle and their recovery window expires. Release adapter-owned session/channel resources according to the attachment contract. The external owner retains the running instance. |

The stable A2A operations and the ACP events have different lifetimes. In particular, ACP v1 cancellation is a notification; confirmation arrives on the original prompt. Session loading can restore conversation history but cannot recreate an outstanding permission callback. [Aether client operations](../../../aether-core/src/a2a_client.rs) · [A2A specification](https://a2a-protocol.org/v1.0.0/specification/) · [ACP prompt turns](https://agentclientprotocol.com/protocol/v1/prompt-turn) · [ACP session setup](https://agentclientprotocol.com/protocol/v1/session-setup)

## Changes in Aether

| Component | Phase 2 change |
|---|---|
| Registry HTTP host | Mount the attachment registration operation, generated Agent Card routes and instance-scoped A2A JSON-RPC handler on the existing listener. Use the existing card validation and register-or-refresh path. Coordinate deregistration with binding retirement. |
| Adapter | Own ACP negotiation, context/session mappings, prompt turns, callbacks and translation of task updates. Persist bindings, tasks, approvals, receipts and terminal results so A2A reads survive attachment loss. |
| Workflow engine and dashboard | Use the existing A2A target resolution, send/get/cancel operations and human gate format. Workflow attempts continue to own dependencies and committed node output. |
| Instance owner | Supply a reachable, authorized channel for the selected instance and session defaults. The owner controls the instance lifecycle. |

## Verification after implementation

- Register two already-running Codex instances, one manually and one through an app. Resolve each by its distinct card name and verify each generated endpoint targets its original instance. Send two independent contexts to A through its A2A URL. At A’s ACP boundary, observe both `session/new` requests and two distinct session IDs returned by A. Check that B received neither request. Continue the first context and observe a prompt with its original session ID on A. Process creation, PIDs and internal worker counts are outside the acceptance criteria.
- With a pending task, deregister its instance. Verify new dispatch stops, the original task remains addressable for cancellation, and the app still owns the instance. Disconnect an instance and verify card refresh cannot restore eligibility for a dead connection. Re-register explicitly with the same name: new dispatch must select the new generation, while the original endpoint still answers reads of its prior tasks.
- Exercise Aether’s unmodified A2A client against the generated endpoint. Verify caller isolation, working snapshots, token-limit failure with partial output, and refusal of unadvertised client capabilities.
- Run a DAG through a real `codex-acp` and `codex app-server`. Dispatch text and JSON, complete the task, and consume its artifact in a native A2A node.
- Deliver two permission requests during one turn. Replay the first answer after the second is visible. Verify the exact options received by Codex and that the second question remains open.
- Test dashboard reconnection, the loss of the process owning the ACP connection, and App Server death separately. While a gate is open, interrupt only the A2A connection and verify that the remote outcome remains unknown until queried again. Separately, leave A2A reachable and sever the ACP callback: verify that the endpoint returns `FAILED`, rejects a late answer, and Aether closes the gate on reconciliation.
- Inject cancellation and acknowledgment loss at the prompt and decision boundaries. Count actual prompt submissions and permission replies, and verify mutation-capable tasks never restart automatically after uncertain execution.
