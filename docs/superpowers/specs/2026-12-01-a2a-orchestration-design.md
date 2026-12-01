# Phase 1 design · A2A orchestration in Aether and AgentVerse

**Status** — Design for approval, December 1, 2026. Covers Aether and AgentVerse. Supersedes the earlier Route 1 sketch.

## Decision and scope

Aether is an Agent2Agent (A2A) client. AgentVerse exposes planners and workers as A2A servers. An operator or application registers an Agent Card URL with Aether. Aether reads the endpoint and skills from that card. AgentVerse can serve any compatible client without knowing where Aether runs.

Aether owns workflow dependencies, scheduling, outputs, failure policy, and human decisions. The agent owns its task, execution context, and any runtime checkpoint. Aether records the association between the two. Phase 1 replaces the Envelope protocol on both sides in a single cutover. Both projects initialize fresh schemas where persistence changes. The A2A-to-ACP adapter, local coding-agent processes, and Codex demonstrations belong to phase 2.

### Approaches considered

| Approach | Consequence | Decision |
|---|---|---|
| A2A and ACP clients inside Aether | The scheduler's runtime must integrate both remote tasks and local coding sessions. | The selected route uses A2A at the agent boundary. A future adapter can register through the same public API. |
| Model each DAG node directly as an A2A task | A node waiting on predecessors has no remote task. Retries or fallback can create several tasks for one node. | Keep separate workflow and remote-task records. |
| Carry Envelope alongside A2A | Both repos would retain two execution and approval paths, plus compatibility testing. | Remove the Envelope implementation, consumers, and fixtures together. |

## Architecture and ownership

```mermaid
flowchart LR
    O["Operator or deployment app"] -->|Agent Card URL| R["Aether registry"]
    U["Caller / MCP"] --> W["Aether workflow engine"]
    H["Human / dashboard"] <-->|question and decision| W
    R -->|resolve name or skill| W
    W <--> D["Aether execution store"]
    W <--> C["Aether A2A client"]
    C <-->|A2A| P["AgentVerse planner"]
    C <-->|A2A| A["AgentVerse worker"]
    C <-->|A2A| T["Other compatible A2A agent"]
    A <--> S["AgentVerse task and session storage"]
```

The registry API and dashboard are Aether management interfaces. MCP remains the caller-facing goal submission interface. A2A is the planner and worker interface. Registering a URL adds an addressable service. Aether does not acquire ownership of the service process.

## Protocol and registration

**Proposed phase 1 binding.** Use A2A 1.0 JSON-RPC over HTTP(S), discovered through the card's `supportedInterfaces`. Aether sends `A2A-Version: 1.0`. The execution path uses `SendMessage`, `GetTask`, and `CancelTask`. AgentVerse implements the binding's core operations, including caller-scoped `ListTasks`, and advertises only its supported optional capabilities. Use polling for task progress. Aether's existing dashboard event stream can publish local state transitions independently. [A2A specification](https://a2a-protocol.org/latest/specification/)

1. An operator or deployment app posts `{"card_url":"https://worker.example/.well-known/agent-card.json"}` to Aether's `POST /registry/agents`. The admin endpoint also accepts a deployment-specific card URL. The same call adds or refreshes a registration.
2. Aether fetches the card, validates the advertised interface and skills, and atomically saves a snapshot. The canonical card URL identifies the registration. A failed refresh preserves the last valid snapshot and records the failure. The response includes the registration ID and discovered name, skill IDs, and endpoint. Existing list, inspect, and deregister operations act on these records.
3. Aether resolves a DAG capability by exact card skill ID and a pinned agent by card name. Among eligible replicas use a stable registration order for new attempts. Periodic card refresh and transport failures inform eligibility. An agent need not implement Aether's old health or event endpoints. Deregistration or card changes affect future assignments. In-flight tasks retain their recorded endpoint, binding, and credential reference.
4. Configure credentials by operator-managed reference. Use the card's declared security scheme and scope credentials to the intended service. Registration accepts URLs from authorized operators or apps under deployment network policy. AgentVerse publishes a public discovery card containing its endpoint and security requirements. It derives task ownership from the authenticated service principal. With today's single configured bearer key, all holders act as one deployment principal, identified by a stable configured name across key rotation. A loopback demo without authentication uses one explicit local principal. Independent principals require distinct authenticated identities. AgentVerse scopes sessions, receipts, task reads, lists, and decisions to that principal and rejects cross-owner access. A submitted user ID cannot confer ownership.

## Dispatch, data, and state

Create the workflow record before contacting the planner. Represent planning as a durable invocation associated with the workflow, outside the user DAG. Resolve the `plan` skill and send the goal. The planner returns a JSON data part containing one `DagSpec`. Validate node IDs, dependency references, resolvability, and acyclicity, then store the plan before dispatching entry nodes. A planner can pause for human input through the same path as a worker.

For a worker, persist an attempt and an outbound message ID before sending. Select the card by skill or agent name. Include the node instruction as a text part and the input as text or structured data according to its type. For fan-in, retain an object keyed by upstream node ID. Capability matching selects a service. A2A does not require every implementation to support an explicit skill selector. Give a multi-skill worker its intended skill and directive in the message text; AgentVerse examples can publish single-purpose cards. Check advertised input and output modes before sending. An incompatible structured handoff is a node error, never a silent conversion to prose.

Request an early task response using `configuration.returnImmediately`. Persist a returned task ID and context immediately. Poll the recorded endpoint until the task needs input or finishes. A direct message response can complete a one-shot invocation. For task results use the completed artifacts. A single text or data part yields its native value. Preserve ordered artifacts and parts when there are several, including media type and file references. Conditional edges read local node output. The planner contract specifically requires the structured DAG. Remove fenced-text DAG parsing and AgentVerse-specific input flattening. [A2A messages and artifacts](https://a2a-protocol.org/latest/specification/)

| Remote observation | Aether workflow action |
|---|---|
| Node dependencies are outstanding | Keep the node pending. It has no remote attempt yet. |
| Task submitted or working | Record remote state. The local node is running. Polling or disconnection alone cannot release edges. |
| Input required | Persist a human gate and park the affected invocation. Its dependents wait. Independent ready branches can make progress. |
| Authentication required | Surface an actionable credential error under the configured service identity. Never interpret it as a human approval. |
| Completed task or direct result message | Commit output and local completion together. Schedule eligible dependents once. |
| Failed, rejected, or canceled task | Record the terminal reason and apply the node's failure policy. A new attempt gets a new message ID. A denied tool request can still yield a successful task if the agent takes an alternative path. |

Connection reuse and local concurrency belong to the client and scheduler. Retain useful queue/concurrency limits as local dispatch policy. Remove factory recreation, process-shutdown settings, and restart-on-failure behavior tied to legacy transports. Apply configured retries or fallback only to an attempt known to have failed, or a send known not to have reached its destination.

### AgentVerse runtime boundary

AgentVerse's A2A handler keeps the received parts and media types in task storage. For its existing text-based agent invocation, it builds model input from the instruction, text parts, and losslessly JSON-serialized data parts. Object keys and array order survive this conversion. This confines text formatting to model input and avoids changing every native strategy. The service advertises only formats its handlers can consume. Application metadata that a DAG node needs can travel as message metadata; credential and routing state stay local.

A native `Done(String)` yields a text part. The planner example configures a structured-output contract for its skill and validates its complete JSON result against the DAG schema before publishing the data part. The schema comes from the planner application; the general AgentVerse service has no Aether dependency. An approved skill checkpoint exposes its stored JSON payload as data and its narrative separately when useful. An interrupt maps to the pending gate below. Erroneous structured output fails the task with a diagnostic.

## Human-in-the-loop

A2A supplies the `INPUT_REQUIRED` state and messages referencing the existing task. For ordinary clarification, display the status message and send the user's text answer on the same task. For tool approvals, skill checkpoints, and phase gates, use the following **application-level convention** between Aether and AgentVerse. It is carried in standard A2A data parts. Arbitrary A2A agents can still ask plain questions. The structured convention is needed only for typed decisions. [A2A task lifecycle](https://a2a-protocol.org/latest/topics/life-of-a-task/)

```json
{"type":"approval.request","version":1,"requestId":"r17","kind":"tool_approval",
 "prompt":"Allow the proposed file edit?","details":{"path":"report.md"},
 "options":[{"id":"allow_once","label":"Allow once"},{"id":"reject","label":"Reject"}]}
```

1. AgentVerse durably records the runtime checkpoint and current request before reporting input required. Its status message carries the prompt and, for typed gates, the data part above. A gate may supply an expiry. The agent advertises a modification option and its expected JSON input only when the runtime supports it.
2. Aether records the remote task reference, request ID, options and deadline. Render the actual action and choices in the dashboard. For text-only questions, identify a gate by its status message ID, or a persisted local gate generation if necessary. Reload outstanding gates from the execution store when the dashboard opens. Scope every decision to the displayed request.
3. A user selects an option or submits text. In one local transaction Aether checks the gate is current and unexpired, records the decision, and enqueues a follow-up with a stable message ID. The follow-up addresses the original `taskId` and `contextId`. For a typed reply, its data part is, for example, `{"type":"approval.response","version":1,"requestId":"r17","optionId":"allow_once"}`. An offered modification may add a JSON value and a rejection may carry a reason.
4. AgentVerse checks the caller, task, pending request, option, and payload. It claims the decision once and hands it to the original session. A repeated identical message returns the recorded outcome. Conflicting, stale, or expired replies cannot trigger another action. A second gate gets a new request ID. Aether advances the DAG only on final success.
5. Preserve the existing deadline rule and operator-triggered expiry. A worker deadline overrides the node default. On expiry, close the gate and fail the local invocation, request remote cancellation if the task is still active, and record its actual outcome separately. A late click cannot reopen it.

## Persistence, restart, and uncertain delivery

The schema below describes fresh logical records. Builders may combine tables where the same atomicity and ownership properties hold.

| Owner | Records and key relationships |
|---|---|
| Aether registry | Registrations keyed by ID with unique card URL, validated card snapshot, name, selected interface, credential reference, eligibility, and indexed skill IDs. |
| Aether execution store | Workflow ID, goal, validated DAG, local state and driver lease. Nodes keyed by workflow and node ID carry dependency state and committed output. Each planner or node attempt stores endpoint, binding, registration reference, outbound message ID, nullable remote task/context IDs, last remote state, times, and diagnostic. |
| Aether gates and deliveries | Pending requests belong to one attempt. Persist prompt, choices, request generation, effective deadline, decision, outbound body and delivery state. Unique attempt/request and message IDs prevent two browser tabs or recovering drivers from creating competing decisions. |
| AgentVerse task store | Caller-scoped contexts map to owned sessions. Each task records context, current state, session/checkpoint reference, pending request, messages and artifacts. Store message receipts keyed by caller and message ID, with payload identity and task association. Retain task and decision records at least as long as the task or pending decision is recoverable. A receipt cannot expire while its task is active. |

**Recovery.** Preserve Aether's operator-triggered recovery and renewable execution lease. Reload unfinished planner and node attempts, leave committed outputs in place, and query known task IDs at their saved endpoints. Refresh the gate from remote state. A decision awaiting delivery is tied to its original gate. If already consumed, reconcile the later task state. If the same gate is still pending, use the saved message ID and body under the replay rules below. Reconcile gate expiry and remote completion under the same driver lease.

**Lost first response.** A2A assigns task IDs on the server. A message ID by itself gives no portable exactly-once guarantee. AgentVerse reserves the message receipt and task atomically before scheduling execution, and deduplicates follow-ups too. Default to replay disabled. An operator may enable same-message-ID replay through a local deployment setting keyed by the exact interface URL and credential reference for a service known to guarantee durable deduplication. Snapshot that decision on the attempt. Registering a card alone never enables replay. The AgentVerse example opts in explicitly. For other agents, an ambiguous send without a task ID becomes a visible delivery-unknown attempt requiring operator reconciliation. Do not issue a fresh task or route it to a fallback. With a known task ID, query before considering another send. A transport timeout and a requested cancellation are distinct from confirmed remote termination. [A2A idempotency and identifiers](https://a2a-protocol.org/latest/specification/)

**AgentVerse recovery.** Keep protocol state consistent with session progress. Persist an interrupt before exposing its prompt and persist the decision claim before resuming. Reconcile committed runtime checkpoints/outputs when republishing task state after a crash. A worker that cannot establish whether an external side effect ran must surface the uncertainty and prevent automatic replay. Aether's workflow lease protects its scheduler; the AgentVerse receipt and task claim protect the worker.

## Repository changes and cutover

| Area | Phase 1 changes |
|---|---|
| Aether core | Replace Envelope types and HTTP transport with the A2A client and local value/result types. Update planner submission, registry/store, health polling, instance dispatch, workflow predicates, supervisor, execution store, and resume/recovery. Remove legacy protocol serialization and public exports. [Dispatch](../../../aether-core/src/orchestrator.rs) · [Supervisor](../../../aether-core/src/supervisor.rs) |
| Aether interfaces | Registry accepts a card URL. Dashboard reads durable gates and submits request-specific text or choices. Route existing automatic decisions, where enabled, through the same scoped validation. MCP submission, result lookup, capability listing, recovery and expiry expose local workflow outcomes. Result lookup uses the durable workflow ID after restart rather than relying on the process-local job cache. Dashboard events use scheduler data. [Dashboard](../../../aether-dashboard/src/server.rs) · [MCP engine](../../../aether-mcp/src/engine.rs) |
| AgentVerse | Implement the card and JSON-RPC service in the optional HTTP surface, backed by the native agent, session ownership, interrupt and resume logic. Publish configured public skills and supported media types. Add durable task/receipt storage for the configured backend and use its caller isolation. Remove the Aether-specific HTTP handlers, DTOs, route aliases, and any helpers used solely by them. Native session, HTTP and MCP features outside the Envelope contract retain their own purpose. Source anchors in the sibling repo include `avs-agent/src/http/mod.rs`, `avs-agent/src/http/aether.rs`, `avs-agent/src/agent/resume.rs`, and `avs-hitl/src/types.rs`. |
| Examples and docs | Convert the echo agent, pipeline and planner examples, registration scripts, fixtures, tests, active README/developer docs and wire-protocol wiki to A2A. Remove callers of both `/aether/{invoke,resume}` and `/v1/aether/{invoke,resume}`. The cross-repo example starts AgentVerse services and registers their card URLs from its launcher. |
| Databases | Initialize the new schemas in fresh stores. Old DB files are outside the input contract. If an old schema is opened, report the mismatch and require a fresh database. Opening a database never silently erases it. |

## Design verification

These are proposed checks for the subsequent implementation, organized by the agreed requirements. The design itself does not claim runtime verification.

| Requirement | Observable evidence |
|---|---|
| A2A is the sole agent wire contract | An independent A2A client fetches the AgentVerse card, sends a task and gets its result. Aether runs a worker against a protocol fixture independent of AgentVerse. Removed Envelope routes and exports are absent. |
| Operator and app registration | Both callers can post the same card URL. Re-registration updates one record. Aether discovers the endpoint and skills without custom agent startup code. |
| Separate workflow and task lifecycles | An AgentVerse planner returns a structured DAG. A two-branch run preserves keyed structured fan-in, records remote task references, and emits one terminal workflow outcome. |
| Human decisions and recovery | Pause an AgentVerse worker, restart Aether, reload the prompt, and answer the original request. The worker acts once and the dependent node runs once. Exercise repeated delivery, expiry, and a second prompt on the same task. |
| Clean replacement and phase boundary | Both repositories run with fresh stores. The end-to-end demonstration uses A2A planners and workers throughout. Phase 2 can add an adapter by registering its card through the existing API. |

**Implementation choices left to the builder** include the Rust A2A library or generated bindings, exact SQL/index layout, polling cadence, and module names. The binding, ownership, wire data, restart behavior and phase boundary above define the proposed contract.
