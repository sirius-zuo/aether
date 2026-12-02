#[allow(dead_code)]
#[path = "support/acp_peer.rs"]
mod acp_peer;
#[allow(dead_code)]
#[path = "support/adapter_http.rs"]
mod adapter_http;

use acp_peer::{peer, stop, update};
use adapter_http::{host, A2A, MANAGEMENT};
use aether_core::{
    A2aClient, AgentCard, Message, Part, SendMessageRequest, SendOutcome, TaskState,
};
use serde_json::{json, Value};

fn prompt(id: &str) -> SendMessageRequest {
    let mut message = Message::user(vec![Part::text("Review this change")]);
    message.message_id = id.into();
    SendMessageRequest::new(message)
}

#[tokio::test]
async fn registration_uses_a2a_auth_and_dispatches_after_refresh() {
    let mut peer = peer("acp").await;
    let host = host(&peer.url).await;
    let registration_url = format!("{}/registry/acp-instances", host.origin);
    let body = json!({"instance_key":"review-a","name":"ACP review","attachment_ref":"peer-a"});
    let unauthorized = host
        .client
        .post(&registration_url)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), 401);
    let missing = host.client.post(&registration_url).bearer_auth(MANAGEMENT).json(
        &json!({"instance_key":"bad","name":"Missing credential","attachment_ref":"no-credential"})
    ).send().await.unwrap();
    assert!(!missing.status().is_success());
    assert!(host
        .registry
        .resolve(Some("Missing credential"), None)
        .await
        .is_err());

    let registered = host
        .client
        .post(&registration_url)
        .bearer_auth(MANAGEMENT)
        .json(&body)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(peer.requests.recv().await.unwrap()["method"], "initialize");
    let again = host.register().await;
    assert_eq!(registered["registration_id"], again.registration_id);
    assert_eq!(
        again.endpoint,
        format!("{}/adapted/{}/a2a", host.origin, again.binding_id)
    );
    let card: AgentCard = host
        .client
        .get(&again.card_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(card.supported_interfaces[0].url, again.endpoint);
    card.validate_bearer_credential(true).unwrap();
    let pinned = host
        .registry
        .resolve(Some("ACP review"), Some("review"))
        .await
        .unwrap();
    assert_eq!(
        pinned,
        host.registry.resolve(None, Some("review")).await.unwrap()
    );
    assert_eq!(pinned.credential_ref.as_deref(), Some("workflow"));
    assert!(A2aClient::new()
        .with_bearer_for_origin(&again.endpoint, "wrong")
        .unwrap()
        .send_message(&pinned.interface, prompt("wrong"))
        .await
        .is_err());
    let refreshed = host.registry.refresh(&again.registration_id).await.unwrap();
    assert_eq!(refreshed.credential_ref, pinned.credential_ref);

    let client = A2aClient::new()
        .with_bearer_for_origin(&again.endpoint, A2A)
        .unwrap();
    let request = prompt("message-1");
    let SendOutcome::Task(task) = client
        .send_message(&pinned.interface, request.clone())
        .await
        .unwrap()
    else {
        panic!("expected a durable task");
    };
    assert_eq!(peer.requests.recv().await.unwrap()["method"], "session/new");
    let acp_prompt = peer.requests.recv().await.unwrap();
    assert_eq!(acp_prompt["method"], "session/prompt");
    let SendOutcome::Task(repeated) = client
        .send_message(&pinned.interface, request)
        .await
        .unwrap()
    else {
        panic!("expected original task");
    };
    assert_eq!(repeated.id, task.id);
    assert_eq!(
        client
            .get_task(&pinned.interface, &task.id, None)
            .await
            .unwrap()
            .status
            .state,
        TaskState::Working
    );
    let page = host
        .client
        .post(&again.endpoint)
        .bearer_auth(A2A)
        .json(&json!({
            "jsonrpc":"2.0","id":1,"method":"ListTasks","params":{"pageSize":1,"historyLength":0}
        }))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(page["result"]["tasks"][0]["id"], task.id);
    assert_eq!(page["result"]["totalSize"], 1);
    assert_eq!(page["result"]["tasks"][0]["history"], json!([]));
    assert!(peer.requests.try_recv().is_err());
    peer.send.send(stop(&acp_prompt, "end_turn")).unwrap();
}

#[tokio::test]
async fn blocking_flags_wait_for_latest_result_and_partials() {
    let mut peer = peer("acp").await;
    let host = host(&peer.url).await;
    let registration = host.register().await;
    peer.requests.recv().await.unwrap();
    for (index, immediately) in [Some(false), None].into_iter().enumerate() {
        let mut params = serde_json::to_value(prompt(&format!("blocking-{index}"))).unwrap();
        if let Some(flag) = immediately {
            params["configuration"] = json!({"returnImmediately":flag});
        }
        let future = tokio::spawn(
            host.client
                .post(&registration.endpoint)
                .bearer_auth(A2A)
                .json(&json!({"jsonrpc":"2.0","id":index,"method":"SendMessage","params":params}))
                .send(),
        );
        peer.requests.recv().await.unwrap();
        let acp_prompt = peer.requests.recv().await.unwrap();
        assert_eq!(acp_prompt["method"], "session/prompt");
        assert!(!future.is_finished());
        let session = acp_prompt["params"]["sessionId"].as_str().unwrap();
        peer.send
            .send(update(
                session,
                json!({"sessionUpdate":"agent_message_chunk",
            "content":{"type":"text","text":"Review text"}}),
            ))
            .unwrap();
        let (reason, state) = if index == 0 {
            ("end_turn", "TASK_STATE_COMPLETED")
        } else {
            ("refusal", "TASK_STATE_FAILED")
        };
        peer.send.send(stop(&acp_prompt, reason)).unwrap();
        let response: Value = future.await.unwrap().unwrap().json().await.unwrap();
        assert_eq!(response["result"]["task"]["status"]["state"], state);
        assert_eq!(
            response["result"]["task"]["artifacts"][0]["parts"][0]["text"],
            "Review text"
        );
    }
}

#[tokio::test]
async fn client_disconnect_leaves_the_accepted_turn_running() {
    let mut peer = peer("acp").await;
    let host = host(&peer.url).await;
    let registration = host.register().await;
    peer.requests.recv().await.unwrap();
    let request = prompt("disconnected");
    let waiting = tokio::spawn(
        host.client
            .post(&registration.endpoint)
            .bearer_auth(A2A)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"SendMessage","params":request}))
            .send(),
    );
    peer.requests.recv().await.unwrap();
    let acp_prompt = peer.requests.recv().await.unwrap();
    waiting.abort();
    let _ = waiting.await;
    let session = acp_prompt["params"]["sessionId"].as_str().unwrap();
    peer.send
        .send(update(
            session,
            json!({"sessionUpdate":"agent_message_chunk",
        "content":{"type":"text","text":"Still running"}}),
        ))
        .unwrap();
    peer.send.send(stop(&acp_prompt, "end_turn")).unwrap();
    let result: Value = host
        .client
        .post(&registration.endpoint)
        .bearer_auth(A2A)
        .json(&json!({"jsonrpc":"2.0","id":2,"method":"SendMessage","params":request}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        result["result"]["task"]["status"]["state"],
        "TASK_STATE_COMPLETED"
    );
    assert_eq!(
        result["result"]["task"]["artifacts"][0]["parts"][0]["text"],
        "Still running"
    );
    assert!(peer.requests.try_recv().is_err());
}
