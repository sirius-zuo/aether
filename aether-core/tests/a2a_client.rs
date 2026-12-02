use aether_core::a2a_client::{
    A2aClient, AgentCard, AgentInterface, Message, Part, SendMessageRequest, SendOutcome,
};
use axum::{extract::State, routing::post, Json, Router};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

type CapturedCalls = Arc<Mutex<Vec<(Value, Option<String>, Option<String>)>>>;

async fn fixture(
    State(calls): State<CapturedCalls>,
    headers: axum::http::HeaderMap,
    Json(request): Json<Value>,
) -> Json<Value> {
    calls.lock().unwrap().push((
        request.clone(),
        headers
            .get("A2A-Version")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned),
        headers
            .get("Authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned),
    ));
    let task = json!({"id":"t-1", "contextId":"c-1", "status":{"state":"TASK_STATE_COMPLETED"}, "artifacts":[
        {"artifactId":"a-1", "parts":[{"text":"first", "mediaType":"text/plain"}]},
        {"artifactId":"a-2", "parts":[{"data":{"answer":42}, "mediaType":"application/json"},{"url":"https://files.example/out.txt", "filename":"out.txt", "mediaType":"text/plain"}]}
    ]});
    let result = if request["method"] == "SendMessage"
        && request["params"]["message"].get("taskId").is_none()
    {
        json!({"message": {"messageId":"m-response", "role":"ROLE_AGENT", "parts":[{"text":"done"}]}})
    } else if request["method"] == "SendMessage" {
        json!({"task":task})
    } else {
        task
    };
    Json(json!({"jsonrpc":"2.0", "id":request["id"], "result":result}))
}

async fn error_fixture(Json(request): Json<Value>) -> Json<Value> {
    Json(
        json!({"jsonrpc":"2.0", "id":request["id"], "error":{"code":-32001,"message":"denied","data":{"retry":false}}}),
    )
}

async fn mismatched_id_fixture(Json(_request): Json<Value>) -> Json<Value> {
    Json(
        json!({"jsonrpc":"2.0", "id":"different", "result":{"message":{"messageId":"m", "role":"ROLE_AGENT", "parts":[{"text":"x"}]}}}),
    )
}

async fn card_fixture() -> Json<Value> {
    Json(
        json!({"name":"fixture", "version":"1.0.0", "supportedInterfaces":[
        {"url":"http://127.0.0.1:1/grpc", "protocolBinding":"GRPC", "protocolVersion":"1.0"},
        {"url":"http://127.0.0.1:2/rpc", "protocolBinding":"JSONRPC", "protocolVersion":"1.0"}
    ], "defaultInputModes":["text/plain"], "defaultOutputModes":["application/json"], "skills":[{"id":"echo", "name":"Echo"}]}),
    )
}

async fn start_fixture() -> (String, CapturedCalls) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/rpc", post(fixture))
        .with_state(calls.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}/rpc"), calls)
}

#[tokio::test]
async fn send_message_uses_a2a_jsonrpc_and_decodes_direct_message() {
    let (endpoint, calls) = start_fixture().await;
    let client = A2aClient::new();
    let request = SendMessageRequest::new(Message::user(vec![Part::text("hello")]));
    let interface = AgentInterface {
        url: endpoint,
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };

    let outcome = client.send_message(&interface, request).await.unwrap();
    assert!(matches!(outcome, SendOutcome::Message(_)));

    let calls = calls.lock().unwrap();
    let (call, version, _) = &calls[0];
    assert_eq!(version.as_deref(), Some("1.0"));
    assert_eq!(call["jsonrpc"], "2.0");
    assert_eq!(call["method"], "SendMessage");
    assert_eq!(call["params"]["configuration"]["returnImmediately"], true);
    assert!(call["params"]["message"].get("taskId").is_none());
    assert!(call["params"]["message"].get("contextId").is_none());
    assert_eq!(call["params"]["message"]["role"], "ROLE_USER");
    assert!(call["params"]["message"]
        .get("messageId")
        .and_then(Value::as_str)
        .is_some());
}

#[tokio::test]
async fn follow_up_and_task_output_preserve_wire_ids_order_and_media_types() {
    let (endpoint, calls) = start_fixture().await;
    let client = A2aClient::new();
    let interface = AgentInterface {
        url: endpoint,
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let followup =
        SendMessageRequest::follow_up(Message::user(vec![Part::text("answer")]), "t-1", "c-1");
    let sent = client.send_message(&interface, followup).await.unwrap();
    assert!(matches!(sent, SendOutcome::Task(_)));
    let task = client.get_task(&interface, "t-1", Some(3)).await.unwrap();
    assert_eq!(task.id, "t-1");
    assert_eq!(
        task.node_output(),
        Some(aether_core::a2a_client::NodeOutput::Artifacts(
            task.artifacts.clone()
        ))
    );
    assert_eq!(task.artifacts[0].parts[0].text.as_deref(), Some("first"));
    assert_eq!(
        task.artifacts[1].parts[0].media_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        task.artifacts[1].parts[1].url.as_deref(),
        Some("https://files.example/out.txt")
    );
    client.cancel_task(&interface, "t-1").await.unwrap();

    let calls = calls.lock().unwrap();
    let sent = &calls[0].0;
    assert_eq!(sent["method"], "SendMessage");
    assert_eq!(sent["params"]["message"]["taskId"], "t-1");
    assert_eq!(sent["params"]["message"]["contextId"], "c-1");
    assert_eq!(calls[1].0["method"], "GetTask");
    assert_eq!(calls[1].0["params"]["historyLength"], 3);
    assert_eq!(calls[2].0["method"], "CancelTask");
}

#[tokio::test]
async fn jsonrpc_error_is_definite_rejection_even_with_http_success() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/rpc", post(error_fixture)))
            .await
            .unwrap()
    });
    let interface = AgentInterface {
        url: format!("http://{address}/rpc"),
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let result = A2aClient::new()
        .send_message(
            &interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await;
    assert!(matches!(
        result,
        Err(aether_core::A2aError::Rejected { code: -32001, .. })
    ));
}

#[tokio::test]
async fn response_with_wrong_jsonrpc_id_is_a_protocol_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route("/rpc", post(mismatched_id_fixture)),
        )
        .await
        .unwrap()
    });
    let interface = AgentInterface {
        url: format!("http://{address}/rpc"),
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let result = A2aClient::new()
        .send_message(
            &interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await;
    assert!(matches!(result, Err(aether_core::A2aError::Protocol(_))));
}

#[tokio::test]
async fn unsupported_binding_is_rejected_before_network_access() {
    let interface = AgentInterface {
        url: "http://127.0.0.1:1/rpc".into(),
        protocol_binding: "GRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let result = A2aClient::new()
        .send_message(&interface, SendMessageRequest::new(Message::user(vec![])))
        .await;
    assert!(matches!(
        result,
        Err(aether_core::A2aError::UnsupportedBinding(_))
    ));
}

#[test]
fn one_text_or_data_part_normalizes_to_its_native_value() {
    use aether_core::a2a_client::{NodeOutput, NodeValue, Task};
    let text: Task = serde_json::from_value(json!({"id":"t", "contextId":"c", "status":{"state":"TASK_STATE_COMPLETED"}, "artifacts":[{"parts":[{"text":"hello"}]}]})).unwrap();
    assert_eq!(
        text.node_output(),
        Some(NodeOutput::Single(NodeValue::Text("hello".into())))
    );
    let data: Task = serde_json::from_value(json!({"id":"t", "contextId":"c", "status":{"state":"TASK_STATE_COMPLETED"}, "artifacts":[{"parts":[{"data":{"answer":42}, "mediaType":"application/json"}]}]})).unwrap();
    assert_eq!(
        data.node_output(),
        Some(NodeOutput::Single(NodeValue::Data(json!({"answer":42}))))
    );
}

#[tokio::test]
async fn a_closed_endpoint_is_reported_as_pre_send_failure() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let interface = AgentInterface {
        url: format!("http://{address}/rpc"),
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let result = A2aClient::new()
        .send_message(
            &interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await;
    assert!(matches!(result, Err(aether_core::A2aError::PreSend(_))));
}

#[tokio::test]
async fn connection_lost_after_receiving_send_is_delivery_unknown() {
    use tokio::io::AsyncReadExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0u8; 2048];
        loop {
            let count = stream.read(&mut chunk).await.unwrap();
            if count == 0 {
                break;
            }
            request.extend_from_slice(&chunk[..count]);
            if let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&request[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                if request.len() >= header_end + 4 + content_length {
                    break;
                }
            }
        }
        // The full SendMessage request arrived; closing without a response leaves
        // the server-side task outcome unknown to this client.
    });
    let interface = AgentInterface {
        url: format!("http://{address}/rpc"),
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    let result = A2aClient::new()
        .send_message(
            &interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await;
    assert!(matches!(
        result,
        Err(aether_core::A2aError::DeliveryUnknown(_))
    ));
}

#[tokio::test]
async fn fetch_card_selects_a_compatible_advertised_interface() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route("/card", axum::routing::get(card_fixture)),
        )
        .await
        .unwrap()
    });
    let resolved = A2aClient::new()
        .fetch_card(&format!("http://{address}/card"))
        .await
        .unwrap();
    assert_eq!(resolved.card.name, "fixture");
    assert_eq!(resolved.interface.protocol_binding, "JSONRPC");
    assert_eq!(resolved.interface.url, "http://127.0.0.1:2/rpc");
    assert_eq!(resolved.card.default_output_modes, vec!["application/json"]);
}

#[test]
fn agent_card_preserves_a2a_security_requirement_and_validates_bearer_credential() {
    let wire = json!({
        "name":"secure-agent",
        "supportedInterfaces":[],
        "skills":[],
        "securitySchemes":{"BearerAuth":{"httpAuthSecurityScheme":{"scheme":"Bearer","bearerFormat":"JWT"}}},
        "securityRequirements":[{"schemes":{"BearerAuth":{"list":[]}}}]
    });
    let card: AgentCard = serde_json::from_value(wire.clone()).unwrap();
    let serialized = serde_json::to_value(&card).unwrap();
    assert_eq!(serialized["securitySchemes"], wire["securitySchemes"]);
    assert_eq!(
        serialized["securityRequirements"],
        wire["securityRequirements"]
    );
    assert!(card.validate_bearer_credential(true).is_ok());
    assert!(card.validate_bearer_credential(false).is_err());

    let legacy_only: AgentCard = serde_json::from_value(json!({
        "name":"legacy-agent",
        "security":{"BearerAuth":[]}
    }))
    .unwrap();
    assert!(legacy_only.validate_bearer_credential(true).is_err());
}

#[tokio::test]
async fn bearer_credentials_are_scoped_to_the_configured_origin() {
    let (endpoint, same_origin_calls) = start_fixture().await;
    let origin = reqwest::Url::parse(&endpoint)
        .unwrap()
        .origin()
        .ascii_serialization();
    let client = A2aClient::new()
        .with_bearer_for_origin(&origin, "secret")
        .unwrap();
    let interface = AgentInterface {
        url: endpoint,
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    client
        .send_message(
            &interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await
        .unwrap();
    assert_eq!(
        same_origin_calls.lock().unwrap()[0].2.as_deref(),
        Some("Bearer secret")
    );

    let (other_endpoint, other_calls) = start_fixture().await;
    let other_interface = AgentInterface {
        url: other_endpoint,
        protocol_binding: "JSONRPC".into(),
        protocol_version: "1.0".into(),
        tenant: None,
    };
    client
        .send_message(
            &other_interface,
            SendMessageRequest::new(Message::user(vec![Part::text("x")])),
        )
        .await
        .unwrap();
    assert_eq!(other_calls.lock().unwrap()[0].2, None);
}
