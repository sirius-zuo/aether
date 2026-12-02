use axum::{extract::Json, response::IntoResponse, routing::post, Router};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    task::JoinHandle,
};
use tokio_tungstenite::{accept_hdr_async, tungstenite::Message};

#[derive(Clone)]
pub struct Frame {
    pub from_agent: bool,
    pub value: Value,
}

pub struct Owner {
    pub url: String,
    pub workspace: PathBuf,
    pub trace: Arc<Mutex<Vec<Frame>>>,
    // Dropping stdin asks codex-acp to shut down its App Server.
    forwarder: JoinHandle<()>,
    model: JoinHandle<()>,
    process: Child,
    root: tempfile::TempDir,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.forwarder.abort();
        self.model.abort();
    }
}

impl Owner {
    pub async fn start(label: &str) -> Self {
        let acp = std::env::var("AETHER_LIVE_CODEX_ACP_BIN")
            .expect("set AETHER_LIVE_CODEX_ACP_BIN to codex-acp 2.12.1");
        let codex = std::env::var("AETHER_LIVE_CODEX_BIN")
            .expect("set AETHER_LIVE_CODEX_BIN to the matching native Codex binary");
        let root = tempfile::Builder::new()
            .prefix("aether-live-acp-")
            .tempdir()
            .unwrap();
        let workspace = root.path().join("workspace");
        let codex_home = root.path().join("codex");
        std::fs::create_dir(&workspace).unwrap();
        std::fs::create_dir(&codex_home).unwrap();
        std::fs::write(workspace.join("demo.txt"), "existing change\n").unwrap();
        let model_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let model_origin = format!("http://{}/v1", model_listener.local_addr().unwrap());
        let model = tokio::spawn(async move {
            let router = Router::new().route("/v1/responses", post(model_response));
            axum::serve(model_listener, router).await.unwrap();
        });
        std::fs::write(
            codex_home.join("config.toml"),
            format!(
                r#"
model = "gpt-5.4"
model_provider = "aether_fixture"
approval_policy = "on-request"
sandbox_mode = "read-only"
web_search = "disabled"
[model_providers.aether_fixture]
name = "Aether scripted review"
base_url = "{model_origin}"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false
request_max_retries = 0
stream_max_retries = 0
"#
            ),
        )
        .unwrap();
        #[cfg(unix)]
        use std::os::unix::fs::PermissionsExt;
        let launcher = root.path().join("app-server");
        std::fs::write(
            &launcher,
            r#"#!/bin/sh
printf '%s\n' "$$" > "$AETHER_FIXTURE_APP_SERVER_PID"
exec "$AETHER_FIXTURE_NATIVE_CODEX" "$@"
"#,
        )
        .unwrap();
        std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).unwrap();
        let stderr = std::fs::File::create(root.path().join("codex-acp.stderr")).unwrap();
        let mut process = Command::new(acp)
            .env("CODEX_HOME", &codex_home)
            .env("CODEX_PATH", launcher)
            .env("AETHER_FIXTURE_NATIVE_CODEX", codex)
            .env(
                "AETHER_FIXTURE_APP_SERVER_PID",
                root.path().join("app-server.pid"),
            )
            .env("MODEL_PROVIDER", "aether_fixture")
            .env("INITIAL_AGENT_MODE", "read-only")
            .env("NO_BROWSER", "1")
            .env_remove("CODEX_CONFIG")
            .env_remove("DEFAULT_AUTH_REQUEST")
            .env_remove("OPENAI_API_KEY")
            .env_remove("CODEX_API_KEY")
            .current_dir(&workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
        let mut stdin = process.stdin.take().unwrap();
        let mut stdout = BufReader::new(process.stdout.take().unwrap()).lines();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/acp", listener.local_addr().unwrap());
        let trace = Arc::new(Mutex::new(Vec::new()));
        let events = trace.clone();
        let forwarder = tokio::spawn(async move {
            let (connection, _) = listener.accept().await.unwrap();
            let mut ws = accept_hdr_async(
                connection,
                |request: &tokio_tungstenite::tungstenite::handshake::server::Request, response| {
                    assert_eq!(request.uri().path(), "/acp");
                    assert_eq!(
                        request.headers()["authorization"],
                        "Bearer fixture-attachment"
                    );
                    Ok(response)
                },
            )
            .await
            .unwrap();
            loop {
                tokio::select! {
                    incoming = ws.next() => match incoming {
                        Some(Ok(Message::Text(text))) => {
                            if let Ok(value) = serde_json::from_str(&text) {
                                events.lock().unwrap().push(Frame {from_agent:false,value});
                            }
                            if stdin.write_all(text.as_bytes()).await.is_err()
                                || stdin.write_all(b"\n").await.is_err() { break; }
                        }
                        Some(Ok(Message::Ping(_))) => { let _ = ws.flush().await; }
                        _ => break,
                    },
                    line = stdout.next_line() => {
                        let Ok(Some(line)) = line else { break };
                        if let Ok(value) = serde_json::from_str(&line) {
                            events.lock().unwrap().push(Frame {from_agent:true,value});
                        }
                        if ws.send(Message::Text(line)).await.is_err() { break; }
                    }
                }
            }
        });
        eprintln!(
            "owner {label}: codex-acp pid={}, workspace={}",
            process.id().unwrap(),
            workspace.display()
        );
        let owner = Self {
            url,
            workspace,
            trace,
            forwarder,
            model,
            process,
            root,
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !owner.root.path().join("app-server.pid").is_file() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("real App Server did not start: {}", owner.diagnostics()));
        owner
    }

    pub fn diagnostics(&self) -> String {
        std::fs::read_to_string(self.root.path().join("codex-acp.stderr")).unwrap_or_default()
    }

    pub async fn stop_app_server(&self) {
        let pid = std::fs::read_to_string(self.root.path().join("app-server.pid")).unwrap();
        let pid: u32 = pid.trim().parse().unwrap();
        assert!(pid > 1 && Some(pid) != self.process.id());
        let outcome = Command::new("/bin/kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await
            .unwrap();
        assert!(
            outcome.success(),
            "failed to stop isolated App Server {pid}"
        );
        eprintln!("stopped only App Server pid {pid}");
    }

    pub fn attachment_open(&self) -> bool {
        !self.forwarder.is_finished()
    }

    pub async fn finish(mut self) {
        self.forwarder.abort();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), self.process.wait()).await;
    }
}

async fn model_response(Json(body): Json<Value>) -> impl IntoResponse {
    let input = body["input"].to_string();
    let calls = input.contains("fixture-review-edit");
    let review = input.contains("add a boundary check");
    let shell = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .find(|name| matches!(*name, "exec_command" | "shell_command"));
    let approval_tool = shell.filter(|_| review && !calls);
    let sequence = if calls {
        "final"
    } else if approval_tool.is_some() {
        "approval"
    } else {
        "ping"
    };
    let response_id = format!("resp_{sequence}");
    let mut frames = Vec::new();
    let mut push = |event: &str, fields: Value| {
        let mut payload = json!({"type":event,"sequence_number":frames.len()});
        payload
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        frames.push(format!("event: {event}\ndata: {payload}\n\n"));
    };
    let response = |status, output| {
        json!({"id":response_id,"object":"response","created_at":1,
        "model":"gpt-5.4","status":status,"output":output,"parallel_tool_calls":false,
        "usage":{"input_tokens":7,"output_tokens":4,"total_tokens":11,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}})
    };
    push(
        "response.created",
        json!({"response":response("in_progress",json!([]))}),
    );
    let item = if let Some(tool) = approval_tool {
        let arguments = json!({
            "command":"printf 'review note\\n' > review-note.txt",
            "sandbox_permissions":"require_escalated",
            "justification":"May the isolated fixture write a review note?"
        });
        let arguments = if tool == "exec_command" {
            let mut arguments = arguments;
            arguments["cmd"] = arguments["command"].take();
            arguments.as_object_mut().unwrap().remove("command");
            arguments
        } else {
            arguments
        };
        let start = json!({"id":"fc_fixture","type":"function_call","status":"in_progress",
            "call_id":"fixture-review-edit","name":tool,"arguments":""});
        push(
            "response.output_item.added",
            json!({"output_index":0,"item":start}),
        );
        let mut end = start;
        end["status"] = json!("completed");
        end["arguments"] = json!(arguments.to_string());
        push(
            "response.function_call_arguments.delta",
            json!({"item_id":"fc_fixture","output_index":0,"delta":end["arguments"]}),
        );
        push(
            "response.function_call_arguments.done",
            json!({"item_id":"fc_fixture","output_index":0,"arguments":end["arguments"]}),
        );
        end
    } else {
        let text = if sequence == "final" {
            "Fixture review completed. No blocking findings."
        } else {
            "Fixture session ready."
        };
        let start = json!({"id":"msg_fixture","type":"message","role":"assistant","status":"in_progress","content":[]});
        push(
            "response.output_item.added",
            json!({"output_index":0,"item":start}),
        );
        push(
            "response.content_part.added",
            json!({"item_id":"msg_fixture","output_index":0,"content_index":0,
            "part":{"type":"output_text","text":"","annotations":[]}}),
        );
        push(
            "response.output_text.delta",
            json!({"item_id":"msg_fixture","output_index":0,"content_index":0,"delta":text}),
        );
        push(
            "response.output_text.done",
            json!({"item_id":"msg_fixture","output_index":0,"content_index":0,"text":text}),
        );
        let mut end = start;
        end["status"] = json!("completed");
        end["content"] = json!([{"type":"output_text","text":text,"annotations":[]}]);
        push(
            "response.content_part.done",
            json!({"item_id":"msg_fixture","output_index":0,"content_index":0,"part":end["content"][0]}),
        );
        end
    };
    push(
        "response.output_item.done",
        json!({"output_index":0,"item":item}),
    );
    push(
        "response.completed",
        json!({"response":response("completed",json!([item]))}),
    );
    ([("content-type", "text/event-stream")], frames.concat())
}
