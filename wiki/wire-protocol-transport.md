# A2A Wire Protocol and Transport

## Purpose

Aether communicates with agents through the A2A 1.0 JSON-RPC HTTP binding. An agent publishes an Agent Card at `/.well-known/agent-card.json`; the card advertises its JSON-RPC interface, supported media types, and skills. Aether selects a registered skill and sends standard A2A messages to the advertised interface URL.

The wire protocol is independent of Aether's management API. Registration, workflow submission, status, and gate decisions are local Aether operations.

## Request flow

```mermaid
sequenceDiagram
    participant Caller
    participant Aether
    participant Registry
    participant Agent
    Caller->>Aether: submit goal
    Aether->>Registry: resolve registered card and skill
    Aether->>Agent: SendMessage (A2A 1.0)
    Agent-->>Aether: Message or Task
    loop While remote task is active
        Aether->>Agent: GetTask (original endpoint)
        Agent-->>Aether: Task state and artifacts
    end
    Aether-->>Caller: workflow state or result
```

Aether preserves the message and part structure, including typed JSON data and ordered artifacts. Workflow fan-in is sent as keyed JSON data using upstream node IDs. Each local attempt persists the destination snapshot, message ID, body, and any remote task/context IDs. Recovery polls the saved endpoint rather than resolving a potentially changed registration.

## Tasks and decisions

A direct message result completes a node. A remote task is polled until it completes, fails, or requests input. An input-required task creates a durable local gate scoped to the Aether attempt and remote request identity. The decision is validated against that gate and delivered as a follow-up A2A message to the original task.

Aether persists the decision outbox before delivery. If delivery becomes ambiguous, it reuses the exact stored message only when the operator configured the exact interface for same-message-ID replay. Otherwise the attempt remains visible for reconciliation. Credential references are attached to the selected destination origin; secret values are supplied by the deployment.

## Registration

The Aether registry accepts `POST /registry/agents` with `{ "card_url": "..." }`. It fetches the card, validates the advertised interface and skills, and stores a registration snapshot. Loopback HTTP must be explicitly enabled for local development. Production deployments should allow approved HTTPS origins and configure destination credentials and replay policy explicitly.

## AgentVerse service

AgentVerse's HTTP feature serves `GET /.well-known/agent-card.json` and A2A 1.0 JSON-RPC at `POST /a2a` when configured with `AgentBuilder::with_a2a`. Its native session and task stores own remote task execution and checkpoint state; Aether owns workflow state and its mapping to those remote task IDs. See the [AgentVerse HTTP sidecar guide](../../agentverse/wiki/http-sidecar.md).

## Source map

- A2A client and wire DTOs: `aether-core/src/a2a_client.rs`
- Card registration and resolution: `aether-core/src/card_registry.rs`
- Durable dispatch and recovery: `aether-core/src/orchestrator.rs`
- Durable attempts and gates: `aether-core/src/execution_store.rs` and `aether-core/src/resume.rs`
