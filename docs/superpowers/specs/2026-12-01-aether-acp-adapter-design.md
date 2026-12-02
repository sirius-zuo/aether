# A2A-to-ACP translation in Aether

**Phase 2 · Proposed design for review · December 1, 2026**

A workflow author should be able to assign a node to Codex by name or skill, pass it the previous node’s output, answer a permission request in Aether, and use its result in the next node. The workflow author should use the same DAG and approval model they use with an A2A agent today. The translation belongs to Aether. AgentVerse participates as an ordinary A2A peer whenever a workflow selects it.

## Registering an ACP-compatible agent

**Proposal.** Extend the existing Aether management operation `POST /registry/agents` so an authorized operator or deployment app can submit either the existing `card_url` form or an ACP target description. For a native A2A agent, its card supplies endpoint and skill metadata. For an ACP agent, the deployment supplies a connection reference and declares the workflow skills the target offers. The ACP handshake can verify protocol version, implementation identity when provided, and capabilities such as session loading. It cannot establish that the deployment offers a particular Aether workflow skill. [ACP initialization](https://agentclientprotocol.com/protocol/v1/initialization)

For example, a deployment configures `team-codex` as a named connection that can open ACP streams to `codex-acp` for the intended workspace. That reference resolves in the owning Aether runtime. It can refer to a preconfigured connector reaching a workspace host. Registering a target then takes one request. The JSON below is a proposed extension of the API.

```json
{
  "acp": {
    "key": "payments-codex",
    "name": "Payments Codex",
    "connection_ref": "team-codex",
    "skills": [
      {"id": "code-review", "name": "Code review", "description": "Review proposed changes to the payments project."}
    ]
  }
}
```

Aether authorizes the management caller to use that reference. The runtime resolves it and performs ACP initialization before making the registration eligible. This check sends no prompt and creates no coding task. The registry stores a stable registration ID, the supplied name and skills, a versioned reference to the connection configuration, and the validated capability snapshot. The translator supplies its supported text and JSON input modes and its output modes. Repeating registration for the same deployment and key refreshes the entry. A failed update reports the diagnostic and preserves the last validated configuration. A later DAG can select `code-review` or pin `Payments Codex` through the normal resolver.

If we select in-process dispatch, that registration is sufficient. If we select hosted HTTP dispatch, Aether additionally materializes an Agent Card and JSON-RPC route for the same registration and returns the card URL. Both choices use one management call. The ACP agent has no Aether-specific registration code. Registry permission alone does not grant the caller the ability to install an executable or supply arbitrary process arguments.

## One placement decision

Package the translator as a Rust module in the Aether project. Both options below ship with Aether and use the same A2A-to-ACP translation. They differ in what the A2A contract means for an adapted target.

| | In-process A2A operations (recommended) | A2A HTTP route hosted by Aether |
|---|---|---|
| Registration result | Aether indexes the submitted ACP target alongside registrations fetched from Agent Card URLs. | Aether also publishes a card URL and JSON-RPC route on the same registration. |
| Dispatch | The orchestrator calls the existing A2A operations and uses the same message, task, and artifact types. A Rust interface selects the HTTP client for a native A2A endpoint or the translator for an adapted target. | The existing A2A client calls the advertised route over HTTP. The route validates caller identity and passes the operation to the translator. |
| Cost | Registry and attempt snapshots must represent an adapted target without an HTTP URL. This is an internal binding to A2A semantics. | Retains actual A2A wire interoperability and URL discovery. Requires authentication, a reachable listener and an advertised origin, including for an otherwise stdio-only deployment. |

**Recommendation for review.** Aether is the sole intended consumer, so prefer the in-process binding if the registry entry described above meets the discovery requirement. If every target must have a fetchable Agent Card and a real A2A JSON-RPC endpoint, choose the hosted route. Native A2A agents retain operator- or application-supplied Agent Card URLs under either choice. Phase 1’s registry currently requires a card URL and a compatible HTTP endpoint. [Phase 1 registration](2026-12-01-a2a-orchestration-design.md#protocol-and-registration) · [Registry implementation](../../../aether-core/src/card_registry.rs)

## Boundaries and the Codex example

```mermaid
flowchart LR
    W["Aether workflow engine"] -->|"A2A task operations"| T["Target selected by name or skill"]
    T -->|"HTTP JSON-RPC"| N["Native A2A agent"]
    T --> B["A2A-to-ACP translator in Aether"]
    B <-->|"Configured ACP connection"| C["codex-acp"]
    C <-->|"Codex App Server protocol"| S["codex app-server"]
    H["Human in Aether"] <-->|"Permission and decision"| W
```

The diagram shows logical calls. It makes no assumption about which machine runs Codex. The translator needs a bidirectional ACP connection and session settings, including a working directory meaningful to the agent. The deployment supplies the connection and the agent-side workspace. For example, a deployment can supply stdio streams connected to a pinned `codex-acp` on a workspace host. `codex-acp` drives `codex app-server`. Agent installation, choice of host, credentials, and process supervision are deployment choices. The DAG carries instructions and data. Workspace paths or executable names in a prompt confer no authority to select a connection.

ACP v1 standardizes stdio and allows custom transports. A hostname or HTTP URL alone does not establish a compatible ACP connection. For the first Codex integration, provide a configured stdio connection, negotiate ACP v1 capabilities, and record the effective target and workspace reference on the session. The deployment may provide these streams through a fixed connector command; its arguments and credentials are operator-controlled. Only advertise client capabilities that the connector and deployment can actually honor. [ACP transports](https://agentclientprotocol.com/protocol/v1/transports) · [ACP session setup](https://agentclientprotocol.com/protocol/v1/session-setup) · [Codex ACP](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/readme-dev.md)

## Task and session contract

| Identity | Meaning |
|---|---|
| Workflow, node and attempt | Aether owns scheduling, dependencies, retries and output commits. An attempt stores the resolved target and the task and context IDs returned on acceptance. |
| A2A context | The translator maps one caller-scoped context on a target to one ACP session. A fresh context creates a session. An explicit existing context can start a later task in that session. If the session is gone and the peer cannot load it, return a continuity error. The caller can explicitly start a fresh context. |
| A2A task | One accepted initial message drives one ACP prompt turn. A permission reply on that task settles a callback inside the original turn. A later independent prompt gets a new task ID. |
| Permission request | A unique durable request ID maps to the exact live ACP callback and its offered option IDs. The callback itself exists only while its connection is live. |

**Accept and run.** Resolve a configured target once per attempt. In one transaction record the initial message receipt and task before dispatch, and return the task ID and context ID promptly to Aether. Persist the dispatch claim before issuing the ACP prompt. Use one active turn per ACP session. Reject a new prompt for a busy session while continuing to accept its approvals and cancellations. Multiple contexts may proceed independently subject to the deployment’s workspace policy. Scope lookups by caller and target. A repeated message ID with identical content resolves to the same task. Reject reuse with different content.

**Translate data.** For the initial Codex skill, accept `text/plain` and `application/json` input. Preserve the order of parts and serialize structured inputs as JSON for the ACP prompt. Keep tool progress separate from the result. Persist the final agent response as a text artifact before marking the task completed. An A2A downstream worker can consume that text directly. A diff can be returned as content when the agent produces one. A path in a status update does not transfer a file or grant a downstream worker access to the checkout. [Aether dispatch and output handling](2026-12-01-a2a-orchestration-design.md#dispatch-data-and-state)

## Human approval, cancellation and completion

1. Codex proposes editing a file and `codex-acp` issues `session/request_permission`. Persist the action summary, offered choices, request ID and task state together. Publish `INPUT_REQUIRED` through Aether’s existing `approval.request` data convention. Repeated task reads return the same question. If multiple callbacks are pending, expose one at a time and retain the others with distinct IDs.
2. Aether parks the node. Its dashboard displays the action and the choices actually offered, including their scope. A human decision travels as an `approval.response` addressing the existing task, context, request ID and exact selected option ID. Plain text cannot authorize a typed permission.
3. The translator validates ownership, current request and option. It claims the decision and records the message receipt atomically before replying on the original callback. Replaying a recorded decision cannot authorize a new operation. Reject a stale or conflicting answer. A denial settles that permission; the agent may still complete the task another way.
4. On `end_turn`, commit artifacts and terminal task state together. Aether may then commit the node output and advance the DAG. On cancellation, close unresolved permissions with the ACP cancelled outcome and issue `session/cancel`. Report `CANCELED` once the prompt confirms it. A timeout or connection loss while stopping is recorded with the last known outcome and possible partial effects. An operator-configured gate deadline uses Aether’s existing expiry policy. [Phase 1 approval format](2026-12-01-a2a-orchestration-design.md#human-in-the-loop) · [ACP permission semantics](https://agentclientprotocol.com/protocol/v1/tool-calls) · [ACP cancellation](https://agentclientprotocol.com/protocol/v1/prompt-turn#cancellation)

## Persistence and restart behavior

Keep the translated task records logically separate from workflow attempts, even when both use Aether’s database. Persist the caller and target, context/session association, task state and diagnostics, artifacts, current approval and choices, decision status, and message receipts. Pin the target configuration identity for an in-flight task. Runtime callbacks and ACP request handles remain in memory. Receipts must survive at least as long as their tasks are addressable.

**Live owner.** For each adapted target, designate one Aether runtime instance to own its ACP connections. Record and fence that ownership in the shared store. Dashboard, MCP and recovery processes can read task snapshots and record commands or decisions in the durable outbox. Only the active owner can consume a command for its connection, deliver an ACP reply, or commit that connection’s state transitions. For an in-process binding this requires the owner to drain submissions, cancellations and decisions recorded by other entry points; a shared database alone cannot deliver a callback. A dashboard restart or a second Aether process starting does not invalidate a healthy owner’s tasks. On owner loss, fence its generation before performing recovery; a replacement cannot recreate another process’s callbacks.

| Event | Required behavior |
|---|---|
| Dashboard reconnects while the translation process and agent remain alive | Reload the open gate. The human can answer the original question. |
| Process owning the ACP connection restarts | Reconcile interrupted tasks before accepting new turns on their sessions. In the first version, fail any dispatched turn whose live callback or final outcome was lost, close its gate, retain artifacts, and record possible partial effects. An accepted task that provably never reached dispatch can be started once. |
| Codex App Server or its ACP peer exits mid-turn | Mark the task failed and invalidate pending replies even when nobody is polling. The workspace may already contain changes. Session loading can recover history for a future turn when advertised. Codex documents that open permissions are cancelled on App Server death. |
| A decision was claimed but delivery to ACP is uncertain | Record the uncertainty and suppress automatic redelivery. Use the recorded receipt to distinguish a previous answer from a new question. If an old turn could still be mutating the workspace, hold further writes there until the deployment establishes that it is safe. |
| Aether loses the acknowledgment for question 1 and question 2 is now open | The current outbox checks the visible question first and can stop with a reconciliation error. The safe first-version result is explicit uncertainty and an untouched question 2. Transparent recovery in this race would require receipt-aware Aether reconciliation. |

Use one attempt and disable fallback for a mutation-capable Codex node by default in the example. A failed turn can have side effects. Starting another turn after inspecting those effects is a separate operator decision. [Aether decision reconciliation](../../../aether-core/src/orchestrator.rs) · [Codex App Server recovery](https://github.com/agentclientprotocol/codex-acp/blob/v2.12.1/readme-dev.md#app-server-recovery)

After loss of an active connection or a cancellation timeout, record the task as failed with uncertain effects and hold further mutation-capable turns for that target/workspace unless termination was confirmed. Record the hold independently of task status. An authorized operator clears it explicitly after verifying the old turn has stopped or replacing the workspace with an isolated one. Clearing a hold cannot reopen the task or authorize a prior permission.

## Verification after implementation

- Run a DAG through a real `codex-acp` and `codex app-server`. Dispatch text and JSON, complete the task, and consume its artifact in a native A2A node.
- Deliver two permission requests during one turn. Replay the first answer after the second is visible. Verify the exact options received by Codex and that the second question remains open.
- Test dashboard reconnection, the loss of the process owning the ACP connection, and App Server death separately. Verify the advertised task state, the gate visible to the human, and whether the original callback is still answerable.
- Inject cancellation and acknowledgment loss at the prompt and decision boundaries. Count actual prompt submissions and permission replies, and verify mutation-capable tasks never restart automatically after uncertain execution.

The Go SDK’s ACP executor is a reference for session serialization and task mapping. A2A Serve and a2acode supply examples of permission correlation and stdio tests. The proposed Aether integration can reuse those patterns without adding a second service or a Go runtime dependency. [Go executor](https://pkg.go.dev/github.com/a2aproject/a2a-go/v2/integrations/executor/a2aacp) · [A2A Serve approvals](https://a2aproject.github.io/a2a-serve/reference/approval-messages/) · [a2acode stdio tests](https://github.com/kanywst/a2acode/blob/v0.9.2/tests/test_live_acp.py)
