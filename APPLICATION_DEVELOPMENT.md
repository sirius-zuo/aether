# Build a custom application with Aether

This walkthrough builds a command-line application that turns a line of text into a word-count report. You will write a Rust caller, register two skills served by Python, and pass structured data between them. The example runs locally with two SQLite files. It needs no model provider, API key, or separate registry process.

To run the finished application, follow the [word-count example](examples/word-count/README.md).

## 1. Define the handoff

For the input `one small example`, the application has the following contract.

| Workflow node | Registered skill | JSON received by the worker | JSON returned by the worker |
| --- | --- | --- | --- |
| `count` | `count_words` | `{"text":"one small example"}` | `{"words":3}` |
| `report` | `format_report` | `{"count":{"words":3}}` | `{"summary":"Word count: 3"}` |

The **skill ID** selects an eligible agent. The **node ID** names one use of that skill in the workflow. Each entry node gets the caller's initial JSON. Each dependent node gets an object keyed by its immediate parents' node IDs, even when it has only one parent. On success the caller gets another object, this time keyed by the terminal node IDs. Here it reads `result["report"]["summary"]`.

## 2. Create the caller project

Start in the Aether checkout with Cargo, the Rust toolchain pinned in [rust-toolchain.toml](rust-toolchain.toml), and Python 3 available. Create a sibling project so its Cargo path dependency resolves to this checkout. The paths below assume the checkout directory is named `aether`.

```sh
cargo new --bin --edition 2021 ../text-report
cd ../text-report
cp ../aether/rust-toolchain.toml .
```

Use this `Cargo.toml` in `text-report`.

```toml
[package]
name = "text-report"
version = "0.1.0"
edition = "2021"

[dependencies]
aether-core = { path = "../aether/aether-core" }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
uuid = { version = "1", features = ["v4"] }
```

## 3. Serve the two skills

Save the following as `worker.py` in `text-report`. Start one instance per skill so each advertises its own Agent Card and endpoint. The card tells Aether where to send JSON-RPC requests and which data formats the worker accepts. The `run_skill` function contains all the domain logic.

```python
import argparse
import json
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def run_skill(skill, payload):
    if skill == "count_words":
        words = payload["text"].split()
        return {"words": len(words)}
    return {"summary": f"Word count: {payload['count']['words']}"}


class Worker(BaseHTTPRequestHandler):
    def send_json(self, body):
        encoded = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self):
        if self.path != "/.well-known/agent-card.json":
            return self.send_error(404)
        self.send_json({
            "name": skill,
            "description": f"Text report worker for {skill}",
            "version": "1.0",
            "capabilities": {},
            "supportedInterfaces": [{
                "url": f"http://127.0.0.1:{port}/a2a",
                "protocolBinding": "JSONRPC",
                "protocolVersion": "1.0",
            }],
            "defaultInputModes": ["text/plain", "application/json"],
            "defaultOutputModes": ["application/json"],
            "skills": [{"id": skill, "name": skill, "description": skill, "tags": []}],
        })

    def do_POST(self):
        if self.path != "/a2a":
            return self.send_error(404)
        rpc = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        reply = {"jsonrpc": "2.0", "id": rpc["id"]}
        if rpc.get("method") != "SendMessage":
            reply["error"] = {"code": -32601, "message": "Method not found"}
        else:
            try:
                parts = rpc["params"]["message"]["parts"]
                payload = next(part["data"] for part in parts if "data" in part)
                output = run_skill(skill, payload)
                reply["result"] = {"message": {
                    "messageId": str(uuid.uuid4()), "role": "ROLE_AGENT",
                    "parts": [{"data": output}],
                }}
            except (KeyError, TypeError, AttributeError, StopIteration):
                reply["error"] = {"code": -32602, "message": f"Invalid input for {skill}"}
        self.send_json(reply)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("skill", choices=["count_words", "format_report"])
    parser.add_argument("port", type=int)
    args = parser.parse_args()
    skill, port = args.skill, args.port
    ThreadingHTTPServer(("127.0.0.1", port), Worker).serve_forever()
```

Aether sends a text instruction and a JSON data part in `params.message.parts`. These deterministic workers read only the data part. A worker that uses instructions can also read the text part. For an immediate result, return **one** text or data part in `result.message.parts`. Aether uses its value as the node output. Returning both incoming parts as the result would fail that contract.

## 4. Register the cards and submit the workflow

Replace `src/main.rs` with the following. The embedded registry fetches the two cards and stores the selected interfaces in `registry.db`. The orchestrator uses `executions.db` for workflow state, attempts, and outputs. Both paths resolve relative to the caller's working directory.

```rust
use aether_core::{
    CardRegistry, CardRegistryStore, DagSpec, ExecutionStore, Orchestrator, Outcome,
    ProgrammaticWorkflow, RegistryPolicy,
};
use serde_json::json;
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = std::env::args().nth(1).ok_or("usage: text-report 'your text'")?;
    let registry = CardRegistry::new(
        CardRegistryStore::open("registry.db")?,
        RegistryPolicy {
            allow_loopback_http: true,
            ..Default::default()
        },
    );
    for port in [9101, 9102] {
        let url = format!("http://127.0.0.1:{port}/.well-known/agent-card.json");
        registry.register_or_refresh(&url).await?;
    }

    let app = Orchestrator::new(registry, ExecutionStore::open("executions.db")?)
        .with_env_credentials()?;
    let dag = DagSpec::parse(&json!({"nodes": [
        {"id": "count", "capability": "count_words"},
        {"id": "report", "capability": "format_report", "depends_on": ["count"]}
    ]}))?;
    let workflow = ProgrammaticWorkflow::new(dag);
    let id = Uuid::new_v4();
    eprintln!("Workflow {id}");

    match app.submit_programmatic(id, workflow, json!({"text": text})).await {
        Outcome::Success(result) => {
            let summary = result["report"]["summary"].as_str().ok_or("missing summary")?;
            println!("{summary}");
        }
        Outcome::Suspended { workflow_id } => eprintln!("Waiting for input on {workflow_id}"),
        Outcome::Failed { node, error } => return Err(format!("{node}: {error}").into()),
        Outcome::Timeout { node } => return Err(format!("{node} timed out").into()),
    }
    Ok(())
}
```

## 5. Run it and check the result

Open three terminals in `text-report`. Keep each worker running while you use the caller.

| Terminal | Command |
| --- | --- |
| 1 | `python3 worker.py count_words 9101` |
| 2 | `python3 worker.py format_report 9102` |
| 3 | `cargo run -- "one small example"` |

The caller writes a workflow UUID to stderr and prints `Word count: 3` to stdout. Run `cargo run -- ""` to exercise the empty-input case. It should print `Word count: 0` under a new workflow ID. Stop the workers with Ctrl-C when finished. Run from the same directory to keep using the same databases.

If registration fails, fetch each card directly, for example with `curl -fsS http://127.0.0.1:9101/.well-known/agent-card.json`. Check its `skills[].id`, the advertised interface URL and port, and the loopback policy. If registration succeeds but a node fails, use the node ID in the caller's error to select the worker. Compare its input lookup and response envelope with the handoff table above.

## 6. Adapt the workflow to your application

| Application change | Where to make it |
| --- | --- |
| Replace word counting with your business operation | Change the handler and its input/output contract. Update the card's skill ID and the DAG's `capability` together. Consumers read results by node ID. |
| Give a worker a per-step directive | Add an `instruction` string to that node. Aether puts it in the text part. Put structured application data in the initial payload or a parent output. |
| Run two independent checks on the same input | Give both entry nodes empty `depends_on` lists. Have a third node depend on both IDs and read one named field per parent. `with_max_concurrency(n)` limits concurrent ready nodes. |
| Run a step only for some inputs | Attach a predicate, for example `workflow.conditional("count", "report", \|v\| v["words"].as_u64().unwrap_or(0) > 0)`. Handle the absent terminal key when the branch is skipped. Keep that policy available for recovery. |
| Select one deployment | Set the node's `agent` to the registered card name. Give nodes distinct IDs when they use the same deployment more than once. |
| Let a planner choose the graph | Register a skill named `plan` and call `app.submit_with_id(id, goal).await`. The planner accepts JSON and returns one JSON data part containing a DAG with the same node format as above. `DagSpec::json_schema()` supplies the schema for structured output. |

Aether validates node IDs, dependencies, cycles, and agent resolution before worker dispatch. A planner-produced graph can use only the skills available to the runtime. For a working example of planner-driven fan-out and fan-in, see the [planner application](examples/llm-planner/README.md).

## 7. Handle long-running work, human input, and restarts

The sample's workers finish inside `SendMessage`. For longer operations, return an A2A task with stable task and context IDs, implement `GetTask` on the advertised interface, and retain the task across worker restarts. When it completes, put the output in the task's artifacts. One artifact with one data part gives the downstream node the same JSON shape as an immediate message.

| Event | Caller action |
| --- | --- |
| A worker needs a decision | The worker reports `TASK_STATE_INPUT_REQUIRED`. On `Outcome::Suspended`, save the workflow UUID and call `app.pending_requests(id).await?`. Show the stored prompt and options to the user. Independent branches may already have completed. |
| The user answers | Send the stored gate key, the owning node ID and a `GateDecisionInput::Text` or `GateDecisionInput::Option` with an offered option ID. For this Rust-defined DAG, call `app.resume_programmatic(id, &workflow, node_id, gate_key, input).await`. Retain a clone of the workflow at submission or reconstruct it. |
| The caller restarts | Reopen the same stores and use `app.recoverable().await?` to find candidates. Rebuild the original DAG and predicates, then call `app.recover_programmatic(id, &workflow).await`. Planner-driven runs use `app.recover(id).await` and `app.resume_execution(id, node_id, gate_key, input).await`. |
| A send may have reached a worker | Inspect the recorded attempt and its remote task before doing the work again. Recovery uses the original endpoint. Same-message-ID replay requires explicit configuration for that interface and a worker that deduplicates on message ID. |

Use `app.execution_store().load_execution(&id.to_string()).await?` to inspect the workflow record and per-node records. Preserve the UUID alongside the application's own job identifier so a client can look up the same run after disconnecting. The [orchestrator](aether-core/src/orchestrator.rs) and [gate types](aether-core/src/resume.rs) define the Rust interfaces.

## 8. Connect shared services

**Registry.** When an operator manages registration centrally, run the registry binary and register each card once using `POST /registry/agents` with a JSON body such as `{"card_url":"http://127.0.0.1:9101/.well-known/agent-card.json"}`. In the caller, replace the registration loop with a registry opened on the same registry database. Set matching origin policies and use absolute database paths across processes. For remote services, configure approved HTTPS origins and map exact interface URLs to credential references. The dispatch process loads their bearer values with `with_env_credentials()`. The registry management bearer is configured separately. See the [registry and ACP setup](README.md#running-the-registry).

**Dashboard.** A long-lived Rust host can start `aether_dashboard::start(AppState::new(app.clone()), config).await?` to expose workflow status and pending requests. Keep the host running while users inspect workflows. The dashboard's resume route calls `resume_execution`. Applications with programmatic DAGs should route decisions through their own `resume_programmatic` handler so the original workflow policy is available. See the [dashboard routes](aether-dashboard/src/server.rs).

**MCP.** Use `aether-mcp` when an MCP client needs to submit goals to a planner and query results by workflow ID. Point `AETHER_DB_PATH` and `AETHER_EXEC_DB_PATH` at the intended stores and register the planner and worker cards before submitting a goal. The binary defaults to stdio. See the [MCP entry point](aether-mcp/src/bin/aether-mcp.rs) and the [development guide](DEVELOPMENT.md) for repository test commands.
