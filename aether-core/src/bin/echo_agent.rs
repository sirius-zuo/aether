use axum::{
    extract::Json,
    routing::{get, post},
    Router,
};
use serde_json::{json, Value};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    let port: u16 = std::env::var("AGENT_PORT")
        .unwrap_or_else(|_| "0".into())
        .parse()
        .unwrap_or(0);
    let listener = TcpListener::bind(format!("127.0.0.1:{port}"))
        .await
        .expect("failed to bind");
    let address = listener.local_addr().unwrap();
    println!("{}", address.port());
    let card = json!({
        "name":"aether-echo",
        "supportedInterfaces":[{"url":format!("http://{address}/a2a"),"protocolBinding":"JSONRPC","protocolVersion":"1.0"}],
        "defaultInputModes":["text/plain","application/json"],
        "defaultOutputModes":["text/plain","application/json"],
        "skills":[{"id":"echo","name":"Echo","inputModes":["text/plain","application/json"],"outputModes":["text/plain","application/json"]}]
    });
    let app = Router::new()
        .route(
            "/.well-known/agent-card.json",
            get(move || {
                let card = card.clone();
                async move { Json(card) }
            }),
        )
        .route("/a2a", post(handle_rpc));
    axum::serve(listener, app).await.unwrap();
}

async fn handle_rpc(Json(request): Json<Value>) -> Json<Value> {
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if method != "SendMessage" {
        return Json(
            json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"method not found"}}),
        );
    }
    let input = request["params"]["message"]["parts"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let response = json!({"message":{
        "messageId":uuid::Uuid::new_v4().to_string(), "role":"ROLE_AGENT",
        "parts":input, "taskId":request["params"]["message"]["taskId"],
        "contextId":request["params"]["message"]["contextId"]
    }});
    Json(json!({"jsonrpc":"2.0","id":id,"result":response}))
}
