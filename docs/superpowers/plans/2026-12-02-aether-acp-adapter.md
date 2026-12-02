# Aether A2A-to-ACP Adapter Implementation Plan

> **For agentic workers:** On execution approval, use `superpowers:subagent-driven-development` or `superpowers:executing-plans`. Steps use checkboxes. Follow the repository’s consolidated review and verification instructions.

**Goal:** Orchestrate an existing ACP-compatible agent through Aether’s ordinary A2A workflow lifecycle. Prove the result with a native A2A producer, a real Codex review task with human approval, and a native A2A consumer.

**Architecture:** Mount an adapter in Aether’s existing registry HTTP service. Its management route attaches to an externally owned instance, publishes an Agent Card and A2A endpoint, and invokes normal registration. The adapter owns remote tasks and translates A2A operations to ACP. Aether continues to own workflow attempts, gates, dependencies and committed outputs.

**Tech stack:** Existing Rust 2021 workspace (MSRV 1.82), Axum 0.7, Tokio, Serde and SQLite. Add a TLS-capable Tokio WebSocket client for the agreed Codex reference attachment. Use Aether’s A2A wire types and registry policies. Keep native AgentVerse outside the build dependency graph.

**Spec:** [Approved Phase 2 design](../specs/2026-12-01-aether-acp-adapter-design.md), revision `0613e8d`. Paths and commands below are relative to the Aether repository.

## Global constraints

- A binding identifies one existing instance. The owner supplies the channel and session defaults. The adapter requests sessions and turns; deployment and process ownership stay with the app running the agent.
- Native and adapted tasks use the same A2A 1.0 JSON-RPC client, DAG, approval format and dashboard. Generated routes live on the existing listener. The example uses one attempt and disables fallback for the mutation-capable Codex node.
- Keep management authorization, A2A task credentials, and ACP attachment credentials separate. Derive task ownership from authentication. Use exact, trusted destination URLs with pinned credential references.
- Operate on the approved spec branch baseline in a new `codex/` implementation branch when execution starts. Use the existing checkout. If delegated, use GPT-6-Luna for coding. Collect task results for one consolidated review, batch in-scope repairs, reuse evidence and obtain one independent sign-off. Bind the SDD ledger at execution time as directed by AGENTS.md.
- All checks below are planned. During implementation use the named targeted tests for red/green feedback. Record the command, revision and observed result so final verification can reuse it.

## Review focus

1. A new generated URL, refresh, and replacement must each retain a usable A2A credential, including old pinned reads (tasks 1, 4, 7).
2. Two HTTP calls can race on the same initial message or approval. A committed receipt and a unique dispatch/decision claim must prevent a second ACP action (tasks 1, 3, 5).
3. A terminal task can precede a human click. A definitely unsent decision must leave the recovery queue with its audit history intact (task 2).
4. A blocking send or an old cancellation can overlap a later question or turn. Scope waiters to task transitions and cancellations to the active turn (tasks 3, 5).
5. TCP loss, a failed ACP turn and a failed A2A read have different consequences. Re-registration must not release an uncertain workspace or revive old callbacks (tasks 5–7).

## Work breakdown

Tasks 1 and 2 are independent. Task 3 can build against its deterministic peer fixture while task 1 lands. Task 4 uses tasks 1 and 3. Task 5 completes interactive execution on the registered endpoint. Task 6 covers interruption and retirement. Task 7 exercises the whole path, including task 2. Keep future test files with prefix `acp_` so targeted Cargo commands select the right suite. Stage each task’s touched files and commit it after its targeted checks; the review gate is consolidated.

**Interfaces shared between tasks** (proposed names; methods performing I/O are async):

| Producer → consumer | Contract |
|---|---|
| Store (1) → endpoint/owner (3–6) | `accept_message(binding_id, principal, &SendMessageRequest) -> Result<Acceptance, AetherError>`, where `Acceptance` distinguishes a newly reserved task from an existing receipt and carries its task ID and revision. `claim_dispatch(task_id, expected_revision) -> Result<bool, AetherError>` gates the sole ACP send. Scope every lookup/mutation to its authorized binding and principal before claiming. |
| Attachment (3) → registration and turn handling (4–5) | `Attachment::connect(&AttachmentConfig) -> Result<Attachment, AetherError>`; `new_session(&SessionDefaults) -> Result<String, AetherError>`. A turn consumes a persisted session ID and ordered prompt parts. Its event stream exposes ACP updates, permission request handles and a final stop reason or transport failure. |
| A2A RPC (4) → workflow and HTTP tests (5–7) | Agent Card advertises exactly `/adapted/{binding_id}/a2a` at the configured public origin. JSON-RPC task IDs and context IDs stay stable across reads, decisions, cancellation and retained terminal results. |
| Shared reconciliation (2) → native and adapted recovery tests (5, 7) | The obsolete transition takes a gate key, driver lease and terminal task snapshot; returns the reconciled invocation outcome. Only a definitely unsent pending decision can take this transition. |

### 1. Persist bindings, tasks and receipts

**Files:** extend `aether-core/src/card_registry.rs` and `lib.rs`; create `aether-core/src/acp_adapter/{mod,store}.rs` and `aether-core/tests/acp_store.rs`.

- [ ] Write file-backed tests for concurrent binding reservations, duplicate submissions, conflicting payloads, context ownership and durable reopen. Assert one task ID and one successful dispatch claim for two identical concurrent submissions; a changed payload under the same message ID is rejected.
- [ ] Add adapter-owned tables to the registry database so binding eligibility and registry snapshots can change in the same transaction. Reuse the existing SQLite connection/locking conventions or expose a crate-private transaction helper. Preserve existing Phase 1 tables and registrations; test opening a populated supported database. Keep workflow attempt and gate data in the existing execution store.
- [ ] Model binding ID, generation, owner, instance key, unique workflow-facing name, attachment reference, stable workspace reference, exact hosted URL, A2A credential reference, registry ID and state (pending/active/unavailable/retiring). Scope contexts, tasks and receipts by binding and authenticated principal. Persist context→session, task snapshot/history/artifacts, dispatch claim, ordered approval records and a receipt keyed by caller/binding/message ID with a deterministic payload fingerprint. Persist a workspace hold independently of binding generation and task state.
- [ ] Implement store operations `reserve_binding`, `accept_message`, `claim_dispatch`, `attach_session`, and `transition_task`. Make task/receipt insertion, question publication, and terminal state/artifacts/question closure atomic. Use a monotonically increasing task revision for waiting readers and conditional transitions. Keep accepted receipts available throughout the task’s recovery window. Check duplicate receipts before fresh-work eligibility and busy-session checks.
- [ ] Run `cargo test -p aether-core --test acp_store` with tests written first, then again with the store implemented. Expected green evidence includes reopen with the original task and decision IDs.

### 2. Reconcile unsent decisions for terminal A2A tasks

**Files:** `aether-core/src/{resume,execution_store,orchestrator}.rs`; `aether-core/tests/{attempt_store,orchestrator}.rs`. This is a shared A2A change.

- [ ] Add a native A2A regression named `terminal_before_unsent_decision`. Park a task at question 1, make the remote task fail, persist a click as pending, and recover twice. Assert zero outbound follow-ups, a closed gate, the saved decision available for audit and the recorded remote terminal outcome. Cover completed-with-output as a second outcome.
- [ ] Add `OutboxState::Obsolete` and its persisted representation. In `deliver_decision`, after authenticated `GetTask` on the pinned URL, handle a terminal task plus definitely unsent `Pending`. Under the workflow driver lease, conditionally settle the outbox, close the gate, and persist terminal attempt state and validated output together. Reuse the normal terminal outcome/output mapping and idempotent downstream commit path. A losing concurrent updater must reload before acting. Ensure `list_pending_outbox` excludes obsolete records.
- [ ] Exercise `PossiblySent`, `DeliveryUnknown`, a timed-out read, and a different still-open question. Preserve the existing reconciliation paths and the identity of any newer question. Run `cargo test -p aether-core --test orchestrator terminal_before_unsent_decision` and the affected `attempt_store` cases. The second recovery must make no additional delivery or output commit.

### 3. Attach to an existing ACP instance and translate a prompt turn

**Files:** `aether-core/Cargo.toml`, `Cargo.lock`, `aether-core/src/acp_adapter/{attachment,turn}.rs`; `aether-core/tests/acp_attachment.rs` and shared test fixture `aether-core/tests/support/acp_peer.rs`.

- [ ] Build a deterministic full-duplex test peer with observable initialize/new/prompt/cancel calls, caller-selected completion barriers, notifications, and permission callbacks. Each peer assigns its own session IDs. Use two peers and assert that two new contexts on A get distinct IDs from A, B receives neither request, and continuing the first context uses its original session.
- [ ] Implement `Attachment::connect(config)` and a connection owner that multiplexes JSON-RPC request IDs, responses, notifications and agent→client requests. For the reference host, use authenticated WebSocket text frames to a fixed per-instance address. Resolve credentials from operator configuration. Perform ACP v1 `initialize` on a fresh exclusive client stream and negotiate only supported features. Keep the reader running while `session/prompt` or a permission response is pending. Prefer typed ACP v1 messages compatible with Rust 1.82; if a full SDK cannot meet the workspace constraints, implement the required wire subset against the protocol fixtures. Verify the WebSocket client and TLS features against the workspace MSRV before locking dependencies. [ACP transports](https://agentclientprotocol.com/protocol/v1/transports)
- [ ] Implement `new_session`, `prompt`, `cancel` and capability-gated session loading on the original live binding. Use the agent-side absolute working directory and configured MCP servers (empty by default). Serialize turns within each session. Persist the session mapping and claim before sending its prompt. On ambiguous session creation fail the attempt with a diagnostic. Explicit existing contexts whose sessions cannot be restored get a continuity error.
- [ ] Preserve part order when translating text and JSON input; reject unsupported media before prompting. Assemble text chunks into the final response artifact and materialize tool progress in task status. Commit completed output on `end_turn`, confirmed cancellation on `cancelled`, and failure with reason and partial artifacts for refusal, resource limits or errors. Return protocol errors for unadvertised filesystem or terminal operations. Cover a failed tool followed by successful turn completion.
- [ ] Run `cargo test -p aether-core --test acp_attachment`. Verify captured ACP envelopes and session IDs rather than worker process counts.

### 4. Publish ordinary authenticated A2A targets and serve task operations

**Files:** `aether-core/src/{bin/aether,registry_server,card_registry,a2a_client}.rs` as needed; new `aether-core/src/acp_adapter/{registration,rpc}.rs`; `aether-core/tests/{acp_http,card_registry}.rs`.

- [ ] Add HTTP tests using the actual registry listener and `A2aClient`. Register via `POST /registry/acp-instances` with `instance_key`, `name` and `attachment_ref`, then fetch the returned card, resolve by name/skill and send the first authenticated message. Exercise manual JSON and an application client against the same operation.
- [ ] Load an operator-owned attachment catalog in the registry host, keyed by reference, and a trusted public base URL for generated cards/routes. Configure allowed management principal, agent-side defaults, attachment address/credential, approved skills and the hosted A2A credential reference. Reuse the existing deployment credential map and origin checks. Reject unknown references, unauthorized callers, conflicting live keys and ambiguous names. The existing registry management token may represent one configured deployment principal. Explicitly secure the adapter-management path when its configured identity is absent. Keep the native `POST /registry/agents` request contract.
- [ ] Mount `GET /adapted/:binding_id/agent-card.json` and `POST /adapted/:binding_id/a2a` on the existing listener. Produce a card advertising A2A 1.0 JSON-RPC, text/JSON input, supported outputs, real auth requirements and only implemented optional features. Use trusted configuration for the exact public URL. Expose the staged card for validation; publish task eligibility only in the binding activation/snapshot transaction. A failed self-fetch/validation must leave no selectable entry or orphan live claim. Avoid holding a database or connection lock during HTTP self-fetch.
- [ ] Extend destination lookup/refresh to inherit the operator’s **A2A** credential reference for the exact adapter-owned URL; verify the bearer contract and resolvability before activation. Persist it through refresh and snapshot it on attempts. Leave native exact-URL policy intact. Test missing references, wrong tokens, repeat registration and refresh. No secret values belong in cards or task records.
- [ ] Implement caller-scoped `SendMessage`, `GetTask`, `ListTasks` and `CancelTask` with the A2A 1.0 request/result envelopes, state names and errors. Reuse Aether’s task/message/artifact representations; add server-side input types for configuration and list filters/pagination. Subscribe blocking callers to persisted task revisions without holding locks; recheck state after subscribing to prevent missed transitions. For `returnImmediately=true`, return after durable acceptance. For false or omitted, return the latest task/status/artifacts at terminal or interrupted state. Apply to initial sends and follow-ups. Repeated reads and deduplicated messages cannot reissue a prompt.
- [ ] Run `cargo test -p aether-core --test acp_http` and affected `card_registry` tests. Verify a held-open prompt, both blocking variants, caller isolation, caller disconnect, status polling, and results/partials. Task 5 completes follow-up and cancellation timing tests.

### 5. Bridge human approvals and cancellation

**Files:** `aether-core/src/acp_adapter/{approval,turn,rpc,store}.rs`; `aether-core/tests/acp_approvals.rs`. Reuse the data-part conventions in `aether-core/src/{resume,orchestrator}.rs`.

- [ ] Inject `session/request_permission` while a turn is active. Commit `INPUT_REQUIRED` plus the exact question ID, action details and offered option IDs before publishing it. Correlate the durable question with its live ACP request handle. Queue concurrent questions with distinct IDs and expose one at a time. A repeated read must retain the same question. Treat normal final agent text as output. Surface an ACP login requirement as a credential condition.
- [ ] Route a typed `approval.response` using principal, binding, task, context, request and option. Claim once, persist the receipt, and send the selected ACP option on the original callback. A denial can still lead to successful completion. Reject free text, wrong options and stale/conflicting decisions. Test duplicate question-1 answers while question 2 is open. For a blocking follow-up wait for the resulting transition beyond the answered question; repeat true/false/omitted timing cases.
- [ ] Serialize approval, expiry, cancellation and terminal transitions. Before dispatch, cancellation suppresses the prompt. For an active turn resolve pending permissions as cancelled and issue `session/cancel`; wait for the prompt’s stop reason before publishing confirmed cancellation. Reject cancellation of terminal tasks and fence the active turn so a late call cannot affect its successor. On timeout or callback loss persist failure with uncertainty and close outstanding questions. Task 6 owns workspace holds and recovery.
- [ ] Run `cargo test -p aether-core --test acp_approvals`. Observe the actual callback reply count, final task, and gate. Run the task-2 stale-click scenario through this adapted endpoint and verify identical Aether behavior.

### 6. Recover, retire and replace bindings

**Files:** new `aether-core/src/acp_adapter/recovery.rs`; adapter store, registration and RPC modules; `aether-core/src/{card_registry,registry_server,health_poller}.rs` where retirement/eligibility is coupled; `aether-core/tests/acp_recovery.rs`.

- [ ] Close the fixture attachment during an approval, between decision claim and callback confirmation, and during session creation. Separately reopen the database after losing the adapter owner, leave the worker alive while disconnecting only an A2A client, and simulate a failed peer turn on a live connection. Check remote states and gate/outbox records separately.
- [ ] Fence the old owner generation on startup/attachment loss. Invalidate live callbacks and close dispatched tasks with diagnostics and recorded artifacts; distinguish a known undispatched prompt. Preserve decisions with uncertain effects without replay. Reject fresh work on the lost binding and fail its card refresh, while retained task reads continue to work. On uncertain termination hold new mutation-capable work for the stable target/workspace across binding generations; provide an authorized deployment action to clear the hold after inspection. A transient failed A2A read leaves the remote outcome unknown.
- [ ] Make deregistration retire the binding before removing it from discovery. Conditional activation/refresh must check the generation at commit time. Continue servicing accepted task IDs for decisions, cancellation and reads through their recovery window. Reject new tasks even in existing contexts; process matching duplicate receipts first. Clean up only adapter-owned resources. Never move old contexts or callbacks onto a new attachment.
- [ ] Re-register explicitly on a fresh attachment: remove old name/skill eligibility before enabling the new URL; establish its authenticated destination independently. Keep original pinned URL and credential usable for outstanding reads. Cover refresh racing retirement, same-address replacement, an uncleared hold under replacement, and live-owner versus dashboard-only restart.
- [ ] Run `cargo test -p aether-core --test acp_recovery`. Assert the client can read a prior task after replacement, that first dispatch on the replacement authenticates and old callbacks cannot be answered.

### 7. Verify the full mixed DAG and deliver operating instructions

**Files:** `aether-core/tests/acp_workflow.rs`, `aether-core/tests/support/acp_peer.rs`, `README.md`. Keep real-host fixture support isolated to these integration tests or their support directory.

- [ ] Implement a deterministic mixed DAG fixture with native A2A producer and consumer endpoints around the adapter. Reuse the workflow APIs and fake A2A agent patterns in `aether-core/tests/orchestrator.rs`. Make the producer send structured input; require a human gate at the review node, pass its output artifact to the consumer, and count exactly one downstream commit. Assert the normal gate/dashboard data, pinned endpoint, working and terminal states. Compare the same visible transitions against a native middle node. Verify failed/cancelled middle nodes never release a success dependency.
- [ ] Add an opt-in `live_codex_mixed_dag` case using a real, already-running `codex-acp` and Codex App Server. Use an owner-side test fixture to supply an authenticated per-instance WebSocket forwarding ACP text frames over that instance’s stdio, or exercise an existing owner app offering that contract. The fixture/owner has exclusive access before initialization, supplies its workspace and auth, and is independent of Aether’s registration and dispatch code. Document exact startup, attachment references, registration request, credentials by reference, a deterministic approval-producing review and how to observe sessions, task IDs and downstream output. A scripted model behind real App Server can provide repeatability. Set one attempt and no fallback for this node. Register two independently addressable, already-running Codex instances (one via a manual request, one via the app registration client). Run the two-context routing check with both present, recording which instance receives each request and the session IDs returned. For the mixed DAG record the real peer version, task transitions and observed handoff; a fake peer alone cannot satisfy this case.
- [ ] Targeted commands: `cargo test -p aether-core --test acp_workflow` and, once the documented existing-instance fixture is ready, `cargo test -p aether-core --test acp_workflow live_codex_mixed_dag -- --ignored --nocapture`. Assert the named live case ran. If external attachment/auth is unavailable, record that precise gap and the independent results already obtained.
- [ ] Collect task results, review once, repair in scope and run one combined verification to fill evidence gaps. Use `cargo fmt --all -- --check`, `cargo check --workspace --all-targets --locked`, `cargo clippy --workspace --all-targets --locked` and the affected workspace tests as applicable. Reuse passing targeted and live runs on the same revision; limit post-repair reruns to affected paths. New task commits should describe the verified behavior. Final independent sign-off maps evidence to the approved criteria below.

## Acceptance evidence

| Approved outcome | Tasks and evidence |
|---|---|
| Full ordinary workflow lifecycle | 7 · mixed DAG, working status, human decision, terminal artifact, one downstream commit, native comparison |
| Authorized registration and dispatch | 1, 4, 6 · first authenticated call after initial/refresh/replacement and original pinned read |
| Session routing | 3, 7 · two distinct sessions on A, no misroute to B, follow-up on original session |
| Ordinary A2A semantics | 3–5 · caller-scoped reads/list, response timing for initial and follow-up messages, progress, partial results, deduplication |
| Approval identity and late decisions | 2, 5, 6 · duplicate/stale answer, terminal-before-click, two recoveries and zero unsent follow-ups delivered |
| Uncertainty and durable recovery | 1, 2, 5–7 · disconnected A2A client, failed ACP turn, crashed owner, lost acknowledgment, expired permission, retained artifacts and held writes |
| Safe cancellation, retirement and replacement | 5–7 · before/after dispatch, stale cancel, no fresh work on retired binding, prior endpoint remains usable |
