#[allow(dead_code)]
#[path = "support/acp_peer.rs"]
mod acp_peer;
#[allow(dead_code)]
#[path = "support/adapter_http.rs"]
mod adapter_http;
#[allow(dead_code)]
#[path = "support/workflow.rs"]
mod workflow;

use adapter_http::{Host, A2A};
use aether_core::{
    A2aClient, ExecutionStore, GateDecisionInput, Orchestrator, Outcome, Task, TaskState,
};
use serde_json::{json, Value};
use tokio::time::{sleep, timeout, Duration};

fn decision(option: &str) -> GateDecisionInput {
    GateDecisionInput::Option {
        option_id: option.into(),
        value: None,
        reason: None,
    }
}

fn task_client(endpoint: &str) -> A2aClient {
    A2aClient::new()
        .with_bearer_for_origin(endpoint, A2A)
        .unwrap()
}

async fn get_task(host: &Host, name: &str, id: &str) -> Task {
    let target = host.registry.resolve(Some(name), None).await.unwrap();
    task_client(&target.interface.url)
        .get_task(&target.interface, id, None)
        .await
        .unwrap()
}

async fn await_state(host: &Host, name: &str, id: &str, state: TaskState) -> Task {
    timeout(Duration::from_secs(20), async {
        loop {
            let task = get_task(host, name, id).await;
            if task.status.state == state {
                return task;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("task {id} did not reach {state:?}"))
}

async fn review_attempt(
    store: &ExecutionStore,
    id: uuid::Uuid,
) -> Option<aether_core::ExecutionAttempt> {
    store.list_attempts(&id.to_string()).await.unwrap().into_iter()
        .find(|attempt| matches!(&attempt.owner.scope, aether_core::AttemptScope::Node { node_id } if node_id == "review"))
}

fn permission(session: &str) -> Value {
    json!({"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{
        "sessionId":session,"toolCall":{"toolCallId":"edit","title":"Review demo.txt"},
        "options":[{"optionId":"allow","name":"Allow once","kind":"allow_once"}]
    }})
}

#[tokio::test]
async fn mixed_dag_uses_the_ordinary_a2a_lifecycle() {
    for stop in ["end_turn", "refusal", "cancelled"] {
        let mut peer = acp_peer::peer("acp").await;
        let host = adapter_http::host(&peer.url).await;
        let registration = host.register().await;
        peer.requests.recv().await.unwrap();
        let (_producer, _consumer, downstream) = workflow::native_inputs(&host.registry).await;
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = ExecutionStore::open(file.path().to_str().unwrap()).unwrap();
        let driver = workflow::driver(host.registry.clone(), store.clone(), A2A);
        let dag = workflow::mixed_dag("ACP review");
        let id = uuid::Uuid::new_v4();
        let running = launch(&driver, id, &dag);
        peer.requests.recv().await.unwrap();
        let prompt = peer.requests.recv().await.unwrap();
        assert!(prompt["params"]["prompt"]
            .to_string()
            .contains("add a boundary check"));
        let session = prompt["params"]["sessionId"].as_str().unwrap();
        let attempt = review_attempt(&store, id).await.unwrap();
        assert_eq!(attempt.target.interface.url, registration.endpoint);
        assert_eq!(attempt.target.credential_ref.as_deref(), Some("workflow"));
        let task = wait_attempt_task(&store, id).await;
        assert_eq!(
            get_task(&host, "ACP review", &task).await.status.state,
            TaskState::Working
        );
        peer.send.send(permission(session)).unwrap();
        assert!(matches!(running.await.unwrap(), Outcome::Suspended { .. }));
        assert_eq!(
            driver.suspended_node(id).await.unwrap().as_deref(),
            Some("review")
        );
        let gate = driver.pending_requests(id).await.unwrap().remove(0);
        assert_eq!(gate.request.prompt, "Review demo.txt");
        assert_eq!(gate.request.options[0].id, "allow");
        assert_eq!(
            get_task(&host, "ACP review", &task).await.status.state,
            TaskState::InputRequired
        );
        assert!(downstream.lock().unwrap().is_empty());
        if stop == "end_turn" {
            let driver1 = driver.clone();
            let dag1 = dag.clone();
            let resume = tokio::spawn(async move {
                driver1
                    .resume_programmatic(id, &dag1, "review", gate.request.key, decision("allow"))
                    .await
            });
            assert_eq!(peer.requests.recv().await.unwrap()["id"], 7);
            peer.send
                .send(acp_peer::update(
                    session,
                    json!({"sessionUpdate":"agent_message_chunk",
                "content":{"type":"text","text":"No blocking findings"}}),
                ))
                .unwrap();
            peer.send.send(acp_peer::stop(&prompt, stop)).unwrap();
            assert!(
                matches!(resume.await.unwrap(),Outcome::Success(ref value) if value["consume"]=="handoff received")
            );
            let task = get_task(&host, "ACP review", &task).await;
            assert_eq!(task.status.state, TaskState::Completed);
            assert_eq!(
                task.artifacts[0].parts[0].text.as_deref(),
                Some("No blocking findings")
            );
            let downstream = downstream.lock().unwrap();
            assert_eq!(downstream.len(), 1);
            assert!(downstream[0].to_string().contains("No blocking findings"));
        } else {
            if stop == "cancelled" {
                let interface = attempt.target.interface.clone();
                let client = task_client(&registration.endpoint);
                let task_id = task.clone();
                let cancel =
                    tokio::spawn(
                        async move { client.cancel_task(&interface, &task_id).await.unwrap() },
                    );
                assert_eq!(peer.requests.recv().await.unwrap()["id"], 7);
                assert_eq!(
                    peer.requests.recv().await.unwrap()["method"],
                    "session/cancel"
                );
                peer.send.send(acp_peer::stop(&prompt, stop)).unwrap();
                assert_eq!(cancel.await.unwrap().status.state, TaskState::Canceled);
            } else {
                peer.send.send(acp_peer::stop(&prompt, stop)).unwrap();
                await_state(&host, "ACP review", &task, TaskState::Failed).await;
            }
            assert!(matches!(
                driver.recover_programmatic(id, &dag).await,
                Outcome::Failed { .. }
            ));
            assert!(downstream.lock().unwrap().is_empty());
        }
        assert!(driver.pending_requests(id).await.unwrap().is_empty());
        assert_eq!(
            store.list_attempts(&id.to_string()).await.unwrap().len(),
            if stop == "end_turn" { 3 } else { 2 }
        );
    }
}

#[tokio::test]
async fn matching_native_middle_node_exposes_the_same_gate_and_handoff() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let peer = acp_peer::peer("unused").await;
    let host = adapter_http::host(&peer.url).await;
    let (_producer, _consumer, downstream) = workflow::native_inputs(&host.registry).await;
    let step = Arc::new(AtomicUsize::new(0));
    let current = step.clone();
    let _native = workflow::native(&host.registry,"Native review",move |request| {
        let mut task = json!({"id":"native-review","contextId":"native-context"});
        let working = request["method"]=="SendMessage" && request["params"]["message"]["taskId"].is_null();
        let answer = request["method"]=="SendMessage" && !working;
        if answer {
            current.store(2,Ordering::SeqCst);
        }
        task["status"] = if working {
            json!({"state":"TASK_STATE_WORKING"})
        } else if current.load(Ordering::SeqCst)==2 {
            task["artifacts"] = json!([{"parts":[{"text":"No blocking findings"}]}]);
            json!({"state":"TASK_STATE_COMPLETED"})
        } else {
            json!({"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"question","role":"ROLE_AGENT","parts":[{"data":{
                "type":"approval.request","version":1,"requestId":"native-ask","kind":"tool_approval",
                "prompt":"Review demo.txt","options":[{"id":"allow","label":"Allow once"}]
            }}]}})
        };
        if request["method"]=="SendMessage" { json!({"task":task}) } else { task }
    }).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = ExecutionStore::open(file.path().to_str().unwrap()).unwrap();
    let driver = workflow::driver(host.registry.clone(), store, A2A);
    let dag = workflow::mixed_dag("Native review");
    let id = uuid::Uuid::new_v4();
    assert!(matches!(
        launch(&driver, id, &dag).await.unwrap(),
        Outcome::Suspended { .. }
    ));
    assert_eq!(
        driver.suspended_node(id).await.unwrap().as_deref(),
        Some("review")
    );
    let gate = driver.pending_requests(id).await.unwrap().remove(0);
    assert_eq!(gate.request.prompt, "Review demo.txt");
    assert_eq!(gate.request.options[0].id, "allow");
    assert!(
        matches!(driver.resume_programmatic(id,&dag,"review",gate.request.key,decision("allow")).await,Outcome::Success(ref out) if out["consume"]=="handoff received")
    );
    let downstream = downstream.lock().unwrap();
    assert_eq!(downstream.len(), 1);
    assert!(downstream[0].to_string().contains("No blocking findings"));
}

fn launch(
    driver: &Orchestrator,
    id: uuid::Uuid,
    dag: &aether_core::ProgrammaticWorkflow,
) -> tokio::task::JoinHandle<Outcome> {
    let driver = driver.clone();
    let dag = dag.clone();
    tokio::spawn(async move {
        driver
            .submit_programmatic(id, dag, json!({"goal":"Review fixture change"}))
            .await
    })
}

async fn wait_attempt_task(store: &ExecutionStore, id: uuid::Uuid) -> String {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some(task) = review_attempt(store, id)
                .await
                .and_then(|attempt| attempt.task_id)
            {
                return task;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("workflow attempt never bound its task")
}

#[cfg(unix)]
#[path = "support/live_codex.rs"]
mod live_codex;

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires the pinned codex-acp and native Codex binaries; see README"]
async fn live_codex_mixed_dag() {
    use adapter_http::{attachment_entry, host_by_entries, MANAGEMENT};
    use aether_core::acp_adapter::registration::{RegisterInstance, RegisteredInstance};
    let a = live_codex::Owner::start("A").await;
    let b = live_codex::Owner::start("B").await;
    let host = host_by_entries(
        [
            (
                "peer-a".into(),
                attachment_entry(&a.url, a.workspace.to_str().unwrap(), None),
            ),
            (
                "peer-b".into(),
                attachment_entry(&b.url, b.workspace.to_str().unwrap(), None),
            ),
        ]
        .into_iter()
        .collect(),
        None,
    )
    .await;
    let first: RegisteredInstance = host
        .client
        .post(format!("{}/registry/acp-instances", host.origin))
        .bearer_auth(MANAGEMENT)
        .json(&json!({"instance_key":"a","name":"Codex A","attachment_ref":"peer-a"}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let second = RegisterInstance {
        instance_key: "b".into(),
        name: "Codex B".into(),
        attachment_ref: "peer-b".into(),
    }
    .send(&host.client, &host.origin, MANAGEMENT)
    .await
    .unwrap();
    assert_ne!(first.endpoint, second.endpoint);
    let target = host.registry.resolve(Some("Codex A"), None).await.unwrap();
    let client = task_client(&first.endpoint);
    let mut contexts: Vec<String> = Vec::new();
    for context in [None, None, Some(0)] {
        let mut message = aether_core::Message::user(vec![aether_core::Part::text("fixture ping")]);
        message.context_id = context.map(|index| contexts[index].clone());
        let outcome = client
            .send_message(
                &target.interface,
                aether_core::SendMessageRequest::new(message),
            )
            .await
            .unwrap();
        let aether_core::SendOutcome::Task(task) = outcome else {
            panic!("expected adapted task")
        };
        if context.is_none() {
            contexts.push(task.context_id.clone());
        }
        let done = await_state(&host, "Codex A", &task.id, TaskState::Completed).await;
        assert!(done.artifacts[0].parts[0]
            .text
            .as_deref()
            .unwrap()
            .contains("Fixture session ready"));
    }
    let trace = a.trace.lock().unwrap().clone();
    let responses: Vec<_> = trace
        .iter()
        .filter(|frame| frame.from_agent)
        .filter_map(|frame| frame.value["result"]["sessionId"].as_str())
        .collect();
    let prompts: Vec<_> = trace
        .iter()
        .filter(|frame| !frame.from_agent && frame.value["method"] == "session/prompt")
        .map(|frame| frame.value["params"]["sessionId"].as_str().unwrap())
        .collect();
    assert_eq!(responses.len(), 2);
    assert_ne!(responses[0], responses[1]);
    assert_eq!(prompts, [responses[0], responses[1], responses[0]]);
    let b_trace = b.trace.lock().unwrap().clone();
    assert!(b_trace
        .iter()
        .all(|frame| frame.value["method"] != "session/new"
            && frame.value["method"] != "session/prompt"));
    for (label, trace) in [("A", &trace), ("B", &b_trace)] {
        let info = trace
            .iter()
            .find_map(|frame| frame.value["result"].get("agentInfo"))
            .unwrap();
        eprintln!("Codex {label} negotiated {info}");
    }
    eprintln!("Codex A new sessions {responses:?}; prompts {prompts:?}; Codex B received no session calls");

    live_review(&host, "Codex A", &a, false).await;
    a.finish().await;
    b.finish().await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires the pinned codex-acp and native Codex binaries; see README"]
async fn live_codex_app_server_exit_during_approval() {
    use adapter_http::{attachment_entry, host_by_entries};
    let owner = live_codex::Owner::start("isolated fault").await;
    let host = host_by_entries(
        [(
            "peer-a".into(),
            attachment_entry(&owner.url, owner.workspace.to_str().unwrap(), None),
        )]
        .into_iter()
        .collect(),
        None,
    )
    .await;
    host.register().await;
    live_review(&host, "ACP review", &owner, true).await;
    owner.finish().await;
}

#[cfg(unix)]
async fn live_review(host: &Host, name: &str, owner: &live_codex::Owner, crash: bool) {
    let (_producer, _consumer, downstream) = workflow::native_inputs(&host.registry).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = ExecutionStore::open(file.path().to_str().unwrap()).unwrap();
    let driver = workflow::driver(host.registry.clone(), store.clone(), A2A);
    let dag = workflow::mixed_dag(name);
    let id = uuid::Uuid::new_v4();
    let running = launch(&driver, id, &dag);
    let task_id = wait_attempt_task(&store, id).await;
    let parked = timeout(Duration::from_secs(25), running)
        .await
        .unwrap_or_else(|_| panic!("no real Codex gate: {}", owner.diagnostics()))
        .unwrap();
    assert!(
        matches!(parked, Outcome::Suspended { .. }),
        "{parked:?}; {}",
        owner.diagnostics()
    );
    let mut gates = driver.pending_requests(id).await.unwrap();
    let gate = gates.remove(0);
    let task = get_task(host, name, &task_id).await;
    assert_eq!(task.status.state, TaskState::InputRequired);
    assert_eq!(
        driver.suspended_node(id).await.unwrap().as_deref(),
        Some("review")
    );
    let data = task.status.message.as_ref().unwrap().parts[0]
        .data
        .as_ref()
        .unwrap();
    let allow = data["options"]
        .as_array()
        .unwrap()
        .iter()
        .find(|option| option["kind"] == "allow_once")
        .unwrap()["id"]
        .as_str()
        .unwrap();
    let attempt = review_attempt(&store, id).await.unwrap();
    eprintln!(
        "task {task_id}, context {}, INPUT_REQUIRED {}",
        task.context_id, data["requestId"]
    );
    assert!(!attempt.target.replay_same_message_id);
    if crash {
        owner.stop_app_server().await;
        let failed = await_state(host, name, &task_id, TaskState::Failed).await;
        let failed_message = failed.status.message.as_ref().unwrap().parts[0]
            .text
            .as_deref()
            .unwrap();
        eprintln!(
            "task {task_id} FAILED; attachment_open={}; {}",
            owner.attachment_open(),
            failed_message.lines().next().unwrap_or_default()
        );
        let late = gate
            .request
            .build_decision(&decision(allow), &task_id, &task.context_id)
            .unwrap();
        let client = task_client(&attempt.target.interface.url);
        assert!(client
            .send_message(&attempt.target.interface, late.outbound)
            .await
            .is_err());
        assert!(matches!(
            driver.recover_programmatic(id, &dag).await,
            Outcome::Failed { .. }
        ));
        assert!(downstream.lock().unwrap().is_empty());
        let trace = owner.trace.lock().unwrap();
        let prompt = trace
            .iter()
            .find(|frame| !frame.from_agent && frame.value["method"] == "session/prompt")
            .unwrap();
        let id = &prompt.value["id"];
        let outcome = trace.iter().find(|frame| {
            frame.from_agent
                && frame.value["id"] == *id
                && (frame.value.get("error").is_some() || frame.value.get("result").is_some())
        });
        let outcome = &outcome
            .expect("Codex must finish the outstanding prompt after App Server exit")
            .value;
        assert_eq!(outcome["error"]["code"], 1001);
        eprintln!(
            "peer returned ACP error {} with data {}",
            outcome["error"]["code"], outcome["error"]["data"]
        );
        assert!(
            owner.attachment_open(),
            "fixture must leave the WebSocket forwarder running"
        );
    } else {
        let resumed = timeout(
            Duration::from_secs(25),
            driver.resume_programmatic(id, &dag, "review", gate.request.key, decision(allow)),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "real Codex did not complete after approval: {}",
                owner.diagnostics()
            )
        });
        assert!(
            matches!(resumed,Outcome::Success(ref result) if result["consume"]=="handoff received"),
            "{resumed:?}"
        );
        let completed = get_task(host, name, &task_id).await;
        assert_eq!(completed.status.state, TaskState::Completed);
        let expected = "Fixture review completed. No blocking findings.";
        let review = completed.artifacts[0].parts[0].text.as_deref().unwrap();
        assert_eq!(review.lines().last(), Some(expected), "{review}");
        assert_eq!(
            std::fs::read_to_string(owner.workspace.join("review-note.txt")).unwrap(),
            "review note\n"
        );
        let downstream = downstream.lock().unwrap();
        assert_eq!(downstream.len(), 1);
        assert!(downstream[0].to_string().contains(expected));
        eprintln!("task {task_id} COMPLETED, one native downstream handoff: {expected}");
    }
    assert!(driver.pending_requests(id).await.unwrap().is_empty());
}
