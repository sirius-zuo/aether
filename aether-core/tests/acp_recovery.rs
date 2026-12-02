#[allow(dead_code)]
#[path = "support/acp_peer.rs"]
mod acp_peer;
#[allow(dead_code)]
#[path = "support/adapter_http.rs"]
mod adapter_http;

use acp_peer::{peer, stop, update};
use adapter_http::{extended_host, host, Host, A2A, MANAGEMENT};
use aether_core::acp_adapter::registration::RegisterInstance;
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Duration};

async fn rpc(host: &Host, url: &str, method: &str, params: Value) -> Value {
    host.client
        .post(url)
        .bearer_auth(A2A)
        .json(&json!({
            "jsonrpc":"2.0","id":1,"method":method,"params":params
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}
fn send_params(id: &str) -> Value {
    json!({"message":{"messageId":id,"role":"ROLE_USER","parts":[{"text":"Review"}]},
        "configuration":{"returnImmediately":true}})
}
fn ask(session: &str) -> Value {
    json!({"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{
        "sessionId":session,"toolCall":{"toolCallId":"edit","title":"Change file"},
        "options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"}]
    }})
}
fn answer(task: &Value, request: &Value) -> Value {
    json!({"message":{"messageId":"answer","taskId":task["id"],"contextId":task["contextId"],
        "role":"ROLE_USER","parts":[{"data":{"type":"approval.response","version":1,
        "requestId":request,"optionId":"allow"}}]},"configuration":{"returnImmediately":true}})
}

async fn wait_state(host: &Host, url: &str, id: &Value, state: &str) -> Value {
    timeout(Duration::from_secs(5), async {
        loop {
            let task = rpc(host, url, "GetTask", json!({"id":id})).await;
            if task["result"]["status"]["state"] == state {
                return task["result"].clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("task never reached expected state")
}

#[tokio::test]
async fn lost_attachment_disables_refresh_and_holds_replacement_workspace() {
    let mut a = peer("a").await;
    let mut b = peer("b").await;
    let host = extended_host(&a.url, Some(&b.url), None, None).await;
    let first = host.register().await;
    a.requests.recv().await.unwrap();
    let task = rpc(&host, &first.endpoint, "SendMessage", send_params("first")).await["result"]
        ["task"]
        .clone();
    a.requests.recv().await.unwrap();
    let prompt = a.requests.recv().await.unwrap();
    let session = prompt["params"]["sessionId"].as_str().unwrap();
    a.send
        .send(update(
            session,
            json!({"sessionUpdate":"agent_message_chunk",
        "content":{"type":"text","text":"partial"}}),
        ))
        .unwrap();
    a.send.send(ask(session)).unwrap();
    let question = wait_state(
        &host,
        &first.endpoint,
        &task["id"],
        "TASK_STATE_INPUT_REQUIRED",
    )
    .await;
    let request = &question["status"]["message"]["parts"][0]["data"]["requestId"];
    a.disconnect();
    let failed = wait_state(&host, &first.endpoint, &task["id"], "TASK_STATE_FAILED").await;
    assert_eq!(failed["artifacts"][0]["parts"][0]["text"], "partial");
    assert!(failed["status"]["message"]["parts"][0]["text"]
        .as_str()
        .unwrap()
        .contains("uncertain"));
    assert!(rpc(
        &host,
        &first.endpoint,
        "SendMessage",
        answer(&task, request)
    )
    .await
    .get("error")
    .is_some());
    assert!(host.registry.refresh(&first.registration_id).await.is_err());
    assert!(host
        .registry
        .resolve(Some("ACP review"), None)
        .await
        .is_err());
    let second = RegisterInstance {
        instance_key: "review-a".into(),
        name: "ACP review".into(),
        attachment_ref: "peer-b".into(),
    }
    .send(&host.client, &host.origin, MANAGEMENT)
    .await
    .unwrap();
    b.requests.recv().await.unwrap();
    assert_ne!(second.endpoint, first.endpoint);
    assert_eq!(
        host.registry
            .resolve(None, Some("review"))
            .await
            .unwrap()
            .interface
            .url,
        second.endpoint
    );
    assert!(
        rpc(&host, &second.endpoint, "SendMessage", send_params("held"))
            .await
            .get("error")
            .is_some()
    );
    let clear = format!(
        "{}/registry/acp-instances/clear-workspace-hold",
        host.origin
    );
    let body = json!({"workspace_ref":"test-workspace"});
    assert_eq!(
        host.client
            .post(&clear)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        host.client
            .post(&clear)
            .bearer_auth(MANAGEMENT)
            .json(&body)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    let started = rpc(&host, &second.endpoint, "SendMessage", send_params("fresh")).await;
    assert!(started["result"]["task"]["id"].is_string());
    assert_eq!(b.requests.recv().await.unwrap()["method"], "session/new");
    assert_eq!(b.requests.recv().await.unwrap()["method"], "session/prompt");
    assert_eq!(
        rpc(&host, &first.endpoint, "GetTask", json!({"id":task["id"]})).await["result"]["id"],
        task["id"]
    );
}

#[tokio::test]
async fn retired_binding_keeps_accepted_callbacks_but_rejects_fresh_messages() {
    let mut peer = peer("a").await;
    let host = host(&peer.url).await;
    let binding = host.register().await;
    peer.requests.recv().await.unwrap();
    let original = send_params("first");
    let task = rpc(&host, &binding.endpoint, "SendMessage", original.clone()).await["result"]
        ["task"]
        .clone();
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    peer.send
        .send(ask(prompt["params"]["sessionId"].as_str().unwrap()))
        .unwrap();
    let question = wait_state(
        &host,
        &binding.endpoint,
        &task["id"],
        "TASK_STATE_INPUT_REQUIRED",
    )
    .await;
    assert!(host
        .registry
        .deregister(&binding.registration_id)
        .await
        .unwrap());
    assert!(host.registry.resolve(None, Some("review")).await.is_err());
    assert!(rpc(
        &host,
        &binding.endpoint,
        "SendMessage",
        send_params("new-context")
    )
    .await
    .get("error")
    .is_some());
    let mut fresh = send_params("new-task");
    fresh["message"]["contextId"] = task["contextId"].clone();
    assert!(rpc(&host, &binding.endpoint, "SendMessage", fresh)
        .await
        .get("error")
        .is_some());
    assert_eq!(
        rpc(&host, &binding.endpoint, "SendMessage", original).await["result"]["task"]["id"],
        task["id"]
    );
    let request = &question["status"]["message"]["parts"][0]["data"]["requestId"];
    assert_eq!(
        rpc(
            &host,
            &binding.endpoint,
            "SendMessage",
            answer(&task, request)
        )
        .await["result"]["task"]["id"],
        task["id"]
    );
    assert_eq!(peer.requests.recv().await.unwrap()["id"], 7);
    peer.send.send(stop(&prompt, "end_turn")).unwrap();
    wait_state(
        &host,
        &binding.endpoint,
        &task["id"],
        "TASK_STATE_COMPLETED",
    )
    .await;
}

#[path = "support/ack_proxy.rs"]
mod ack_proxy;
#[path = "support/workflow.rs"]
mod workflow;

#[tokio::test]
async fn lost_initial_send_ack() {
    lost_ack(false).await;
}

#[tokio::test]
async fn lost_approval_ack() {
    lost_ack(true).await;
}

async fn lost_ack(approval: bool) {
    use aether_core::{DeliveryState, ExecutionStore, GateDecisionInput, OutboxState, Outcome};
    let mut peer = peer("ack").await;
    let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let public = format!("http://{}", front.local_addr().unwrap());
    let host = extended_host(&peer.url, None, None, Some(public)).await;
    let mut proxy = ack_proxy::proxy(front, host.backend.clone(), approval);
    let registration = host.register().await;
    peer.requests.recv().await.unwrap();
    let (_producer, _consumer, downstream) = workflow::native_inputs(&host.registry).await;
    let dag = workflow::mixed_dag("ACP review");
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    let store = ExecutionStore::open(path).unwrap();
    let driver = workflow::driver(host.registry.clone(), store.clone(), A2A);
    let id = uuid::Uuid::new_v4();
    let starting = {
        let driver = driver.clone();
        let dag = dag.clone();
        tokio::spawn(async move {
            driver
                .submit_programmatic(id, dag, json!({"change":"review"}))
                .await
        })
    };
    assert_eq!(peer.requests.recv().await.unwrap()["method"], "session/new");
    let prompt = peer.requests.recv().await.unwrap();
    assert_eq!(prompt["method"], "session/prompt");
    let session = prompt["params"]["sessionId"].as_str().unwrap();
    if approval {
        peer.send.send(ask(session)).unwrap();
    }
    let starting = starting.await.unwrap();
    let mut key = None;
    if approval {
        assert!(
            matches!(starting, Outcome::Suspended { .. }),
            "{starting:?}"
        );
        let gate = driver.pending_requests(id).await.unwrap().remove(0);
        key = Some(gate.request.key.clone());
        let outcome = driver
            .resume_programmatic(
                id,
                &dag,
                "review",
                gate.request.key,
                GateDecisionInput::Option {
                    option_id: "allow".into(),
                    value: None,
                    reason: None,
                },
            )
            .await;
        assert!(matches!(outcome, Outcome::Failed { .. }));
        assert_eq!(peer.requests.recv().await.unwrap()["id"], 7);
    } else {
        assert!(matches!(starting, Outcome::Failed { .. }), "{starting:?}");
    }
    let dropped = timeout(Duration::from_secs(3), &mut proxy.dropped)
        .await
        .unwrap()
        .unwrap();
    peer.send
        .send(update(
            session,
            json!({"sessionUpdate":"agent_message_chunk",
        "content":{"type":"text","text":"Review from accepted turn"}}),
        ))
        .unwrap();
    peer.send.send(stop(&prompt, "end_turn")).unwrap();
    wait_state(
        &host,
        &registration.endpoint,
        &dropped["id"],
        "TASK_STATE_COMPLETED",
    )
    .await;
    let attempts = store.list_attempts(&id.to_string()).await.unwrap();
    let review = attempts
        .iter()
        .find(|attempt| matches!(&attempt.owner.scope, aether_core::AttemptScope::Node { node_id } if node_id == "review"))
        .unwrap();
    assert!(!review.target.replay_same_message_id);
    if let Some(key) = &key {
        assert_eq!(review.task_id.as_deref(), dropped["id"].as_str());
        assert_eq!(
            store.load_gate(key).await.unwrap().unwrap().outbox_state,
            Some(OutboxState::DeliveryUnknown)
        );
    } else {
        assert!(review.task_id.is_none());
        assert_eq!(review.delivery_state, DeliveryState::DeliveryUnknown);
    }
    drop(driver);
    drop(store);

    let reopened = ExecutionStore::open(path).unwrap();
    let restarted = workflow::driver(host.registry.clone(), reopened.clone(), A2A);
    for _ in 0..2 {
        let outcome = restarted.recover_programmatic(id, &dag).await;
        if approval {
            assert!(
                matches!(outcome,Outcome::Success(ref output) if output["consume"]=="handoff received"),
                "{outcome:?}"
            );
        } else {
            assert!(matches!(outcome, Outcome::Failed { .. }), "{outcome:?}");
        }
    }
    if let Some(key) = key {
        assert_eq!(
            reopened
                .load_gate(&key)
                .await
                .unwrap()
                .unwrap()
                .outbox_state,
            Some(OutboxState::Accepted)
        );
    }
    assert_eq!(downstream.lock().unwrap().len(), usize::from(approval));
    let tasks = rpc(&host, &registration.endpoint, "ListTasks", json!({})).await;
    assert_eq!(tasks["result"]["totalSize"], 1);
    assert!(peer.requests.try_recv().is_err());
}

#[tokio::test]
async fn isolated_session_creation_loss_records_no_prompt_and_does_not_hold_workspace() {
    let mut a = acp_peer::peer_with_session_barrier("a", true).await;
    let address = a
        .url
        .trim_start_matches("ws://")
        .trim_end_matches("/acp")
        .to_owned();
    let host = host(&a.url).await;
    let first = host.register().await;
    a.requests.recv().await.unwrap();
    let task = rpc(&host, &first.endpoint, "SendMessage", send_params("first")).await["result"]
        ["task"]
        .clone();
    assert_eq!(a.requests.recv().await.unwrap()["method"], "session/new");
    a.disconnect();
    let failed = wait_state(&host, &first.endpoint, &task["id"], "TASK_STATE_FAILED").await;
    let diagnostic = failed["status"]["message"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert!(diagnostic.contains("prompt was never sent"), "{diagnostic}");
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();
    let mut b = acp_peer::peer_on(listener, "same-address", false);
    let second = host.register().await;
    b.requests.recv().await.unwrap();
    assert_ne!(first.binding_id, second.binding_id);
    assert_ne!(first.endpoint, second.endpoint);
    let response = rpc(
        &host,
        &second.endpoint,
        "SendMessage",
        send_params("second"),
    )
    .await;
    assert!(response["result"]["task"]["id"].is_string(), "{response}");
    assert_eq!(b.requests.recv().await.unwrap()["method"], "session/new");
    assert_eq!(b.requests.recv().await.unwrap()["method"], "session/prompt");
}

#[tokio::test]
async fn registry_reader_reopen_preserves_live_gate_but_owner_recovery_fences_it() {
    use aether_core::acp_adapter::registration::{Adapter, AdapterConfig};
    use aether_core::{CardRegistry, CardRegistryStore};
    let mut peer = peer("owner").await;
    let host = host(&peer.url).await;
    let binding = host.register().await;
    peer.requests.recv().await.unwrap();
    let task = rpc(
        &host,
        &binding.endpoint,
        "SendMessage",
        send_params("first"),
    )
    .await["result"]["task"]
        .clone();
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    peer.send
        .send(ask(prompt["params"]["sessionId"].as_str().unwrap()))
        .unwrap();
    let question = wait_state(
        &host,
        &binding.endpoint,
        &task["id"],
        "TASK_STATE_INPUT_REQUIRED",
    )
    .await;
    let reopened = CardRegistry::new(
        CardRegistryStore::open(host._db.path().to_str().unwrap()).unwrap(),
        host.registry.policy().clone(),
    );
    assert_eq!(
        reopened
            .resolve(None, Some("review"))
            .await
            .unwrap()
            .interface
            .url,
        binding.endpoint
    );
    assert_eq!(
        rpc(
            &host,
            &binding.endpoint,
            "GetTask",
            json!({"id":task["id"]})
        )
        .await["result"],
        question
    );
    let restarted = Adapter::new(
        reopened.clone(),
        AdapterConfig {
            public_origin: host.origin.clone(),
            management_principal: "owner".into(),
            attachments: Default::default(),
        },
        Default::default(),
    )
    .unwrap();
    restarted.recover_owner().await.unwrap();
    assert!(reopened.resolve(None, Some("review")).await.is_err());
    let result = rpc(
        &host,
        &binding.endpoint,
        "GetTask",
        json!({"id":task["id"]}),
    )
    .await;
    assert_eq!(result["result"]["status"]["state"], "TASK_STATE_FAILED");
    let request = &question["status"]["message"]["parts"][0]["data"]["requestId"];
    assert!(rpc(
        &host,
        &binding.endpoint,
        "SendMessage",
        answer(&task, request)
    )
    .await
    .get("error")
    .is_some());
    assert!(peer.requests.try_recv().is_err());
}

#[tokio::test]
async fn failed_turn_on_live_connection_does_not_disable_the_binding() {
    let mut peer = peer("a").await;
    let host = host(&peer.url).await;
    let binding = host.register().await;
    peer.requests.recv().await.unwrap();
    let task = rpc(
        &host,
        &binding.endpoint,
        "SendMessage",
        send_params("first"),
    )
    .await["result"]["task"]
        .clone();
    peer.requests.recv().await.unwrap();
    let prompt = peer.requests.recv().await.unwrap();
    peer.send
        .send(json!({"jsonrpc":"2.0","id":prompt["id"],"error":{
            "code":-32603,"message":"peer turn failed"
        }}))
        .unwrap();
    wait_state(&host, &binding.endpoint, &task["id"], "TASK_STATE_FAILED").await;
    assert!(
        host.registry
            .refresh(&binding.registration_id)
            .await
            .unwrap()
            .eligible
    );
    let mut continuation = send_params("second");
    continuation["message"]["contextId"] = task["contextId"].clone();
    let response = rpc(&host, &binding.endpoint, "SendMessage", continuation).await;
    assert!(response["result"]["task"]["id"].is_string(), "{response}");
    let continued = peer.requests.recv().await.unwrap();
    assert_eq!(continued["method"], "session/prompt");
    assert_eq!(
        continued["params"]["sessionId"],
        prompt["params"]["sessionId"]
    );
}
