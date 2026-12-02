#[allow(dead_code)]
#[path = "support/acp_peer.rs"]
mod acp_peer;
#[allow(dead_code)]
#[path = "support/adapter_http.rs"]
mod adapter_http;

use acp_peer::{peer, stop, update};
use adapter_http::{host, A2A};
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Duration};

async fn rpc(client: &reqwest::Client, url: &str, method: &str, params: Value) -> Value {
    client
        .post(url)
        .bearer_auth(A2A)
        .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

fn permission(session: &str, id: u32, title: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"session/request_permission","params":{
        "sessionId":session,
        "toolCall":{"toolCallId":format!("tool-{id}"),"title":title,"kind":"edit"},
        "options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"},
            {"optionId":"deny","name":"Reject once","kind":"reject_once"}]
    }})
}

fn decision(
    task: &Value,
    question: &Value,
    id: &str,
    option: &str,
    immediately: Option<bool>,
) -> Value {
    let mut params = json!({"message":{"messageId":id,"role":"ROLE_USER","taskId":task["id"],
        "contextId":task["contextId"],"parts":[{"data":{"type":"approval.response","version":1,
            "requestId":question["requestId"],"optionId":option}}]}});
    if let Some(flag) = immediately {
        params["configuration"] = json!({"returnImmediately":flag});
    }
    params
}

async fn get_question(client: &reqwest::Client, url: &str, id: &Value) -> Value {
    timeout(Duration::from_secs(3), async {
        loop {
            let result = rpc(client, url, "GetTask", json!({"id":id})).await;
            if result["result"]["status"]["state"] == "TASK_STATE_INPUT_REQUIRED" {
                return result["result"]["status"]["message"]["parts"][0]["data"].clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ACP question was not published")
}

#[tokio::test]
async fn only_one_callback_is_answered_and_follow_up_waits_for_the_next_question() {
    for immediately in [Some(true), Some(false), None] {
        let mut peer = peer("acp").await;
        let host = host(&peer.url).await;
        let registered = host.register().await;
        let url = registered.endpoint.as_str();
        peer.requests.recv().await.unwrap();
        let first = rpc(
            &host.client,
            url,
            "SendMessage",
            json!({
                "message":{"messageId":"initial","role":"ROLE_USER","parts":[{"text":"Review"}]},
                "configuration":{"returnImmediately":true}
            }),
        )
        .await;
        let task = &first["result"]["task"];
        peer.requests.recv().await.unwrap();
        let prompt = peer.requests.recv().await.unwrap();
        let session = prompt["params"]["sessionId"].as_str().unwrap();

        peer.send
            .send(permission(session, 7, "Edit first file"))
            .unwrap();
        peer.send
            .send(permission(session, 8, "Edit second file"))
            .unwrap();
        let first_question = get_question(&host.client, url, &task["id"]).await;
        assert_eq!(first_question["prompt"], "Edit first file");
        assert_eq!(first_question["options"][0]["id"], "allow");
        assert_eq!(
            get_question(&host.client, url, &task["id"]).await,
            first_question
        );

        let invalid = decision(task, &first_question, "wrong", "invented", Some(true));
        assert!(rpc(&host.client, url, "SendMessage", invalid)
            .await
            .get("error")
            .is_some());
        let mut free_text = decision(task, &first_question, "plain", "deny", Some(true));
        free_text["message"]["parts"] = json!([{"text":"deny"}]);
        assert!(rpc(&host.client, url, "SendMessage", free_text)
            .await
            .get("error")
            .is_some());

        let answer = decision(task, &first_question, "answer-1", "deny", immediately);
        let client = host.client.clone();
        let endpoint = url.to_string();
        let initial = answer.clone();
        let waiting =
            tokio::spawn(async move { rpc(&client, &endpoint, "SendMessage", initial).await });
        let callback = peer.requests.recv().await.unwrap();
        assert_eq!(
            callback,
            json!({"jsonrpc":"2.0","id":7,
            "result":{"outcome":{"outcome":"selected","optionId":"deny"}}})
        );
        let response = waiting.await.unwrap();
        let second_question = get_question(&host.client, url, &task["id"]).await;
        assert_eq!(second_question["prompt"], "Edit second file");
        assert_ne!(first_question["requestId"], second_question["requestId"]);
        if immediately != Some(true) {
            assert_eq!(
                response["result"]["task"]["status"]["message"]["parts"][0]["data"],
                second_question
            );
        } else {
            assert_eq!(response["result"]["task"]["id"], task["id"]);
        }
        let duplicate = rpc(&host.client, url, "SendMessage", answer).await;
        assert_eq!(duplicate["result"]["task"]["id"], task["id"]);
        assert_eq!(
            get_question(&host.client, url, &task["id"]).await,
            second_question
        );
        let stale = decision(task, &first_question, "stale", "allow", Some(true));
        assert!(rpc(&host.client, url, "SendMessage", stale)
            .await
            .get("error")
            .is_some());

        let second = decision(task, &second_question, "answer-2", "allow", immediately);
        let client = host.client.clone();
        let endpoint = url.to_string();
        let finishing =
            tokio::spawn(async move { rpc(&client, &endpoint, "SendMessage", second).await });
        assert_eq!(peer.requests.recv().await.unwrap()["id"], 8);
        if immediately != Some(true) {
            assert!(!finishing.is_finished());
        }
        assert!(peer.requests.try_recv().is_err());
        peer.send
            .send(update(
                session,
                json!({"sessionUpdate":"agent_message_chunk",
            "content":{"type":"text","text":"Review completed despite denial"}}),
            ))
            .unwrap();
        peer.send.send(stop(&prompt, "end_turn")).unwrap();
        let final_response = finishing.await.unwrap();
        if immediately != Some(true) {
            assert_eq!(
                final_response["result"]["task"]["status"]["state"],
                "TASK_STATE_COMPLETED"
            );
            assert_eq!(
                final_response["result"]["task"]["artifacts"][0]["parts"][0]["text"],
                "Review completed despite denial"
            );
        }
    }
}

#[tokio::test]
async fn cancellation_closes_pending_permission_and_waits_for_peer_confirmation() {
    let mut peer = peer("acp").await;
    let host = host(&peer.url).await;
    let registered = host.register().await;
    let url = registered.endpoint.as_str();
    peer.requests.recv().await.unwrap();
    let first = rpc(
        &host.client,
        url,
        "SendMessage",
        json!({
            "message":{"messageId":"initial","role":"ROLE_USER","parts":[{"text":"Review"}]},
            "configuration":{"returnImmediately":true}
        }),
    )
    .await;
    let task = &first["result"]["task"];
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    let session = prompt["params"]["sessionId"].as_str().unwrap();
    peer.send.send(permission(session, 7, "Edit")).unwrap();
    let question = get_question(&host.client, url, &task["id"]).await;
    let client = host.client.clone();
    let endpoint = url.to_owned();
    let params = json!({"id":task["id"]});
    let cancel = tokio::spawn(async move { rpc(&client, &endpoint, "CancelTask", params).await });
    assert_eq!(
        peer.requests.recv().await.unwrap(),
        json!({"jsonrpc":"2.0","id":7,"result":{"outcome":{"outcome":"cancelled"}}})
    );
    assert_eq!(
        peer.requests.recv().await.unwrap()["method"],
        "session/cancel"
    );
    assert!(!cancel.is_finished());
    assert!(rpc(
        &host.client,
        url,
        "SendMessage",
        decision(task, &question, "late", "allow", Some(true))
    )
    .await
    .get("error")
    .is_some());
    peer.send.send(stop(&prompt, "cancelled")).unwrap();
    assert_eq!(
        cancel.await.unwrap()["result"]["status"]["state"],
        "TASK_STATE_CANCELED"
    );
    assert!(
        rpc(&host.client, url, "CancelTask", json!({"id":task["id"]}))
            .await
            .get("error")
            .is_some()
    );
}

#[tokio::test]
async fn cancellation_before_dispatch_never_sends_a_prompt() {
    let mut peer = acp_peer::peer_with_session_barrier("acp", true).await;
    let host = host(&peer.url).await;
    let registered = host.register().await;
    let url = registered.endpoint.as_str();
    peer.requests.recv().await.unwrap();
    let first = rpc(
        &host.client,
        url,
        "SendMessage",
        json!({
            "message":{"messageId":"initial","role":"ROLE_USER","parts":[{"text":"Review"}]},
            "configuration":{"returnImmediately":true}
        }),
    )
    .await;
    let task = &first["result"]["task"];
    let session = peer.requests.recv().await.unwrap();
    assert_eq!(session["method"], "session/new");
    let cancelled = rpc(&host.client, url, "CancelTask", json!({"id":task["id"]})).await;
    assert_eq!(
        cancelled["result"]["status"]["state"],
        "TASK_STATE_CANCELED"
    );
    peer.send
        .send(json!({"jsonrpc":"2.0","id":session["id"],"result":{"sessionId":"allocated"}}))
        .unwrap();
    assert!(timeout(Duration::from_millis(100), peer.requests.recv())
        .await
        .is_err());
    assert_eq!(
        rpc(&host.client, url, "GetTask", json!({"id":task["id"]})).await["result"]["status"]
            ["state"],
        "TASK_STATE_CANCELED"
    );
}

#[tokio::test]
async fn terminal_before_unsent_decision_at_adapted_endpoint() {
    use aether_core::{
        DagSpec, ExecutionStore, GateDecisionInput, Orchestrator, OutboxState, Outcome,
        ProgrammaticWorkflow,
    };

    let mut peer = peer("acp").await;
    let host = host(&peer.url).await;
    let registered = host.register().await;
    peer.requests.recv().await.unwrap();
    let execution_file = tempfile::NamedTempFile::new().unwrap();
    let store = ExecutionStore::open(execution_file.path().to_str().unwrap()).unwrap();
    let driver = Orchestrator::new(host.registry.clone(), store.clone())
        .with_credentials([("workflow".into(), A2A.into())].into_iter().collect());
    let workflow = ProgrammaticWorkflow::new(
        DagSpec::parse(&json!({
            "nodes":[{"id":"review","agent":"ACP review","depends_on":[]}]
        }))
        .unwrap(),
    );
    let id = uuid::Uuid::new_v4();
    let running = {
        let driver = driver.clone();
        let workflow = workflow.clone();
        tokio::spawn(async move {
            driver
                .submit_programmatic(id, workflow, json!({"change":1}))
                .await
        })
    };
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    let session = prompt["params"]["sessionId"].as_str().unwrap();
    peer.send.send(permission(session, 7, "Edit")).unwrap();
    assert!(matches!(running.await.unwrap(), Outcome::Suspended { .. }));
    let gate = driver.pending_requests(id).await.unwrap().remove(0);
    let key = gate.request.key.clone();
    let attempt = store.load_attempt(&key.attempt_id).await.unwrap().unwrap();
    let task_id = attempt.task_id.as_deref().unwrap();
    peer.send.send(stop(&prompt, "refusal")).unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            let task = rpc(
                &host.client,
                &registered.endpoint,
                "GetTask",
                json!({"id":task_id}),
            )
            .await;
            if task["result"]["status"]["state"] == "TASK_STATE_FAILED" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let saved = gate
        .request
        .build_decision(
            &GateDecisionInput::Option {
                option_id: "allow".into(),
                value: None,
                reason: None,
            },
            task_id,
            attempt.context_id.as_deref().unwrap(),
        )
        .unwrap();
    store
        .record_decision(key.clone(), saved.clone())
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            driver.recover_programmatic(id, &workflow).await,
            Outcome::Failed { .. }
        ));
        let audit = store.load_gate(&key).await.unwrap().unwrap();
        assert_eq!(audit.decision, Some(saved.clone()));
        assert_eq!(audit.outbox_state, Some(OutboxState::Obsolete));
        assert_eq!(
            store
                .load_attempt(&key.attempt_id)
                .await
                .unwrap()
                .unwrap()
                .last_remote_state
                .as_deref(),
            Some("Failed")
        );
        assert!(driver.pending_requests(id).await.unwrap().is_empty());
        assert!(store
            .list_pending_outbox(&id.to_string())
            .await
            .unwrap()
            .is_empty());
    }
    assert!(peer.requests.try_recv().is_err());
}

#[tokio::test]
async fn expired_permission_is_closed_and_cancels_original_turn() {
    let mut peer = peer("acp").await;
    let host = adapter_http::host_with_timeout(&peer.url, Some(1)).await;
    let registered = host.register().await;
    let url = registered.endpoint.as_str();
    peer.requests.recv().await.unwrap();
    let first = rpc(
        &host.client,
        url,
        "SendMessage",
        json!({
            "message":{"messageId":"initial","role":"ROLE_USER","parts":[{"text":"Review"}]},
            "configuration":{"returnImmediately":true}
        }),
    )
    .await;
    let task = &first["result"]["task"];
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    let session = prompt["params"]["sessionId"].as_str().unwrap();
    peer.send.send(permission(session, 7, "Edit")).unwrap();
    let question = get_question(&host.client, url, &task["id"]).await;
    assert!(question["deadline"].is_string());
    let cancelled = timeout(Duration::from_secs(3), peer.requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cancelled,
        json!({"jsonrpc":"2.0","id":7,"result":{"outcome":{"outcome":"cancelled"}}})
    );
    assert_eq!(
        peer.requests.recv().await.unwrap()["method"],
        "session/cancel"
    );
    let late = decision(task, &question, "late", "allow", Some(true));
    assert!(rpc(&host.client, url, "SendMessage", late)
        .await
        .get("error")
        .is_some());
    peer.send.send(stop(&prompt, "cancelled")).unwrap();
}

#[tokio::test]
async fn cancelled_session_creation_cannot_bind_its_successors_context() {
    let mut peer = acp_peer::peer_with_session_barrier("acp", true).await;
    let host = host(&peer.url).await;
    let registered = host.register().await;
    let url = registered.endpoint.as_str();
    peer.requests.recv().await.unwrap();
    let original = rpc(
        &host.client,
        url,
        "SendMessage",
        json!({
            "message":{"messageId":"first","role":"ROLE_USER","parts":[{"text":"Review"}]},
            "configuration":{"returnImmediately":true}
        }),
    )
    .await;
    let task = &original["result"]["task"];
    let old = peer.requests.recv().await.unwrap();
    assert_eq!(old["method"], "session/new");
    assert_eq!(
        rpc(&host.client, url, "CancelTask", json!({"id":task["id"]})).await["result"]["status"]
            ["state"],
        "TASK_STATE_CANCELED"
    );
    let successor = rpc(
        &host.client,
        url,
        "SendMessage",
        json!({
            "message":{"messageId":"successor","role":"ROLE_USER","contextId":task["contextId"],
                "parts":[{"text":"Continue"}]},"configuration":{"returnImmediately":true}
        }),
    )
    .await;
    assert!(successor["result"]["task"]["id"].is_string());
    let new = peer.requests.recv().await.unwrap();
    assert_eq!(new["method"], "session/new");
    peer.send
        .send(json!({"jsonrpc":"2.0","id":old["id"],"result":{"sessionId":"cancelled"}}))
        .unwrap();
    assert!(timeout(Duration::from_millis(100), peer.requests.recv())
        .await
        .is_err());
    peer.send
        .send(json!({"jsonrpc":"2.0","id":new["id"],"result":{"sessionId":"successor"}}))
        .unwrap();
    let prompt = timeout(Duration::from_secs(2), peer.requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prompt["method"], "session/prompt");
    assert_eq!(prompt["params"]["sessionId"], "successor");
    peer.send.send(stop(&prompt, "end_turn")).unwrap();
}
