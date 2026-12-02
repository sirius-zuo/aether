use aether_core::a2a_client::{Message, Part, SendMessageRequest};
use aether_core::card_registry::{CardRegistry, DestinationConfig, RegistryPolicy, RegistryStore};
use aether_core::execution_store::{AttemptOwner, AttemptScope};
use aether_core::orchestrator::Orchestrator;
use aether_core::{ExecutionStore, Outcome};
use axum::{
    extract::{Json, State},
    routing::{get, post},
    Router,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use tempfile::NamedTempFile;
use tokio::net::TcpListener;

struct AgentFixture {
    card_url: String,
    endpoint: String,
}

async fn agent<F>(name: &'static str, skills: Vec<&'static str>, handler: F) -> AgentFixture
where
    F: Fn(Value) -> Value + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let endpoint = format!("http://{addr}/rpc");
    let card = json!({
        "name": name,
        "supportedInterfaces": [{"url":endpoint,"protocolBinding":"JSONRPC","protocolVersion":"1.0"}],
        "defaultInputModes": ["application/json"], "defaultOutputModes": ["application/json"],
        "skills": skills.into_iter().map(|id| json!({"id":id,"name":id,"inputModes":if id == "text-only" { vec!["text/plain"] } else { vec!["application/json"] },"outputModes":["application/json"]})).collect::<Vec<_>>()
    });
    let handler: Arc<dyn Fn(Value) -> Value + Send + Sync> = Arc::new(handler);
    let app = Router::new()
        .route(
            "/card",
            get({
                let card = card.clone();
                move || async move { Json(card) }
            }),
        )
        .route(
            "/rpc",
            post(
                |State(handler): State<Arc<dyn Fn(Value) -> Value + Send + Sync>>,
                 Json(request): Json<Value>| async move {
                    let id = request.get("id").cloned().unwrap_or(Value::Null);
                    let result = handler(request);
                    if result.is_null() {
                        return axum::response::IntoResponse::into_response(
                            axum::http::StatusCode::GATEWAY_TIMEOUT,
                        );
                    }
                    axum::response::IntoResponse::into_response(Json(
                        json!({"jsonrpc":"2.0","id":id,"result":result}),
                    ))
                },
            ),
        )
        .with_state(handler);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    AgentFixture {
        card_url: format!("http://{addr}/card"),
        endpoint,
    }
}

fn stores() -> (CardRegistry, ExecutionStore) {
    let card_file = NamedTempFile::new().unwrap();
    let card_path = card_file.path().to_owned();
    std::mem::forget(card_file);
    let exec_file = NamedTempFile::new().unwrap();
    let exec_path = exec_file.path().to_owned();
    std::mem::forget(exec_file);
    let store = RegistryStore::open(card_path.to_str().unwrap()).unwrap();
    let registry = CardRegistry::new(
        store,
        RegistryPolicy {
            allow_loopback_http: true,
            ..RegistryPolicy::default()
        },
    );
    (
        registry,
        ExecutionStore::open(exec_path.to_str().unwrap()).unwrap(),
    )
}

async fn register(registry: &CardRegistry, fixture: &AgentFixture) {
    let origin = reqwest::Url::parse(&fixture.endpoint)
        .unwrap()
        .origin()
        .ascii_serialization();
    // Rebuild policy with the fixture origin allowed for card fetch and RPC validation.
    let _ = origin;
    registry
        .register_or_refresh(&fixture.card_url)
        .await
        .unwrap();
}

#[tokio::test]
async fn a2a_planner_and_worker_exchange_typed_parts_and_finish_durably() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent("planner", vec!["plan"], move |request| {
        assert_eq!(request["params"]["message"]["parts"][1]["data"]["goal"], "demo");
        json!({"message":{"messageId":"planner-result","role":"ROLE_AGENT","parts":[{"data":dag}],"taskId":null,"contextId":null}})
    }).await;
    let worker = agent("worker", vec!["work"], |request| {
        assert_eq!(request["params"]["configuration"]["returnImmediately"], true);
        json!({"message":{"messageId":"worker-result","role":"ROLE_AGENT","parts":[{"text":"finished"}]}})
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    // Explicitly permit each fixture origin in the registry policy by using the
    // loopback policy; card URLs and endpoints are both loopback HTTP.
    let outcome = Orchestrator::new(registry, exec.clone())
        .submit(json!({"goal":"demo"}))
        .await;
    assert!(
        matches!(outcome, Outcome::Success(ref value) if value["work"] == "finished"),
        "{outcome:?}"
    );
    let all = exec.list_executions().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].status, aether_core::ExecutionStatus::Succeeded);
    assert_eq!(
        exec.list_attempts(&all[0].workflow_id).await.unwrap().len(),
        2
    );
}

#[tokio::test]
async fn a2a_cyclic_plan_fails_before_any_worker_runs() {
    let dag = json!({"nodes":[
        {"id":"a","capability":"work","depends_on":["b"]},
        {"id":"b","capability":"work","depends_on":["a"]}
    ]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let worker = agent("worker", vec!["work"], move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"w","role":"ROLE_AGENT","parts":[{"text":"never"}]}})
    })
    .await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let outcome = Orchestrator::new(registry, exec).submit(json!(null)).await;
    assert!(matches!(outcome, Outcome::Failed { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a2a_named_fan_in_preserves_upstream_node_ids() {
    let dag = json!({"nodes":[
        {"id":"left","capability":"left","depends_on":[]},
        {"id":"right","capability":"right","depends_on":[]},
        {"id":"merge","capability":"merge","depends_on":["left","right"]}
    ]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let branch = |result: &'static str| move |_| json!({"message":{"messageId":result,"role":"ROLE_AGENT","parts":[{"data":{"value":result}}]}});
    let left = agent("left", vec!["left"], branch("L")).await;
    let right = agent("right", vec!["right"], branch("R")).await;
    let merge = agent("merge", vec!["merge"], |request| {
        let input = &request["params"]["message"]["parts"][1]["data"];
        assert_eq!(input["left"]["value"], "L");
        assert_eq!(input["right"]["value"], "R");
        json!({"message":{"messageId":"m","role":"ROLE_AGENT","parts":[{"text":"merged"}]}})
    })
    .await;
    let (registry, exec) = stores();
    for fixture in [&planner, &left, &right, &merge] {
        register(&registry, fixture).await;
    }
    let outcome = Orchestrator::new(registry, exec)
        .submit(json!({"initial":1}))
        .await;
    assert!(
        matches!(outcome, Outcome::Success(ref v) if v["merge"] == "merged"),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn a2a_parked_branch_does_not_block_newly_ready_sibling_work() {
    let dag = json!({"nodes":[
        {"id":"needs_input","capability":"needs_input","depends_on":[]},
        {"id":"source","capability":"source","depends_on":[]},
        {"id":"child","capability":"child","depends_on":["source"]}
    ]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let gate = agent("gate", vec!["needs_input"], |request| {
        if request["method"] == "SendMessage" {
            json!({"task":{"id":"gate-task","contextId":"gate-context","status":{"state":"TASK_STATE_SUBMITTED"}}})
        } else {
            json!({"id":"gate-task","contextId":"gate-context","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"prompt","role":"ROLE_AGENT","parts":[{"text":"Need input"}]}}})
        }
    }).await;
    let source = agent("source", vec!["source"], |_| {
        json!({"message":{"messageId":"source-out","role":"ROLE_AGENT","parts":[{"data":{"v":1}}]}})
    }).await;
    let child_calls = Arc::new(AtomicUsize::new(0));
    let child_count = child_calls.clone();
    let child = agent("child", vec!["child"], move |_| {
        child_count.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"child-out","role":"ROLE_AGENT","parts":[{"text":"ran"}]}})
    })
    .await;
    let (registry, _) = stores();
    for fixture in [&planner, &gate, &source, &child] {
        register(&registry, fixture).await;
    }
    let result = Orchestrator::new(registry, stores().1)
        .submit(json!(null))
        .await;
    assert!(matches!(result, Outcome::Suspended { .. }), "{result:?}");
    assert_eq!(child_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a2a_selected_skill_controls_json_mode_validation() {
    let dag =
        json!({"nodes":[{"id":"work","agent":"worker","capability":"text-only","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let worker = agent("worker", vec!["json-first", "text-only"], move |_| {
        count.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"w","role":"ROLE_AGENT","parts":[{"text":"unexpected"}]}})
    })
    .await;
    let (registry, _) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let result = Orchestrator::new(registry, stores().1)
        .submit(json!(null))
        .await;
    assert!(matches!(result, Outcome::Failed { .. }), "{result:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a2a_configured_credential_requires_an_advertised_bearer_security_requirement() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let worker_calls = Arc::new(AtomicUsize::new(0));
    let worker_count = worker_calls.clone();
    let worker = agent("worker", vec!["work"], move |_| {
        worker_count.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"w","role":"ROLE_AGENT","parts":[{"text":"unexpected"}]}})
    })
    .await;
    let card_file = NamedTempFile::new().unwrap();
    let card_path = card_file.path().to_owned();
    std::mem::forget(card_file);
    let exec_file = NamedTempFile::new().unwrap();
    let exec_path = exec_file.path().to_owned();
    std::mem::forget(exec_file);
    let registry = CardRegistry::new(
        RegistryStore::open(card_path.to_str().unwrap()).unwrap(),
        RegistryPolicy {
            allow_loopback_http: true,
            destinations: vec![DestinationConfig {
                interface_url: worker.endpoint.clone(),
                credential_ref: Some("worker-token".into()),
                replay_same_message_id: false,
            }],
            ..RegistryPolicy::default()
        },
    );
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(
        registry,
        ExecutionStore::open(exec_path.to_str().unwrap()).unwrap(),
    )
    .with_credentials(HashMap::from([("worker-token".into(), "secret".into())]));
    let result = orchestrator.submit(json!(null)).await;
    assert!(matches!(result, Outcome::Failed { .. }), "{result:?}");
    assert_eq!(worker_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a2a_planner_input_required_is_saved_as_a_local_gate() {
    let planner = agent("planner", vec!["plan"], |request| {
        if request["method"] == "SendMessage" {
            json!({"task":{"id":"planner-task","contextId":"planner-context","status":{"state":"TASK_STATE_SUBMITTED"}}})
        } else {
            json!({"id":"planner-task","contextId":"planner-context","status":{
                "state":"TASK_STATE_INPUT_REQUIRED",
                "message":{"messageId":"planner-prompt","role":"ROLE_AGENT","parts":[
                    {"text":"Choose a plan"},
                    {"data":{"type":"approval.request","version":1,"requestId":"planner-request","kind":"clarification","prompt":"Choose a plan","options":[{"id":"continue","label":"Continue"}]}}
                ]}
            }})
        }
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    let orchestrator = Orchestrator::new(registry, exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    orchestrator
        .accept_goal(workflow_id, json!({"goal":"needs clarification"}))
        .await
        .unwrap();
    let outcome = orchestrator.drive_accepted(workflow_id).await;
    assert!(matches!(outcome, Outcome::Suspended { workflow_id: id } if id == workflow_id));
    let gates = orchestrator.pending_requests(workflow_id).await.unwrap();
    assert_eq!(gates.len(), 1);
    assert_eq!(gates[0].request.prompt, "Choose a plan");
    assert_eq!(gates[0].request.options[0].id, "continue");
    assert_eq!(
        exec.load_execution(&workflow_id.to_string())
            .await
            .unwrap()
            .unwrap()
            .0
            .status,
        aether_core::ExecutionStatus::Suspended
    );
}

#[tokio::test]
async fn a2a_missing_planner_persists_terminal_workflow_failure() {
    let (registry, exec) = stores();
    let orchestrator = Orchestrator::new(registry, exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    orchestrator
        .accept_goal(workflow_id, json!({"goal":"x"}))
        .await
        .unwrap();
    assert!(matches!(
        orchestrator.drive_accepted(workflow_id).await,
        Outcome::Failed { .. }
    ));
    let record = exec
        .load_execution(&workflow_id.to_string())
        .await
        .unwrap()
        .unwrap()
        .0;
    assert_eq!(record.status, aether_core::ExecutionStatus::Failed);
    assert!(record.error.is_some());
}

#[tokio::test]
async fn a2a_recovery_delivers_a_saved_decision_and_commits_its_output() {
    let dag = json!({"nodes":[{"id":"gate","capability":"gate","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let sends = Arc::new(AtomicUsize::new(0));
    let send_count = sends.clone();
    let worker = agent("gate", vec!["gate"], move |request| {
        if request["method"] == "SendMessage" {
            let n = send_count.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                json!({"task":{"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_SUBMITTED"}}})
            } else {
                assert_eq!(request["params"]["message"]["taskId"], "worker-task");
                assert_eq!(request["params"]["message"]["contextId"], "ctx");
                assert_eq!(request["params"]["message"]["parts"][0]["data"]["requestId"], "req-1");
                json!({"task":{"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_COMPLETED"},"artifacts":[{"parts":[{"data":{"answer":42}}]}]}})
            }
        } else {
            json!({"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"gate-prompt","role":"ROLE_AGENT","parts":[{"data":{"type":"approval.request","version":1,"requestId":"req-1","kind":"tool_approval","prompt":"Proceed?","options":[{"id":"allow_once","label":"Allow once"}]}}]}}})
        }
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(registry, exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    let first = orchestrator
        .submit_with_id(workflow_id, json!({"goal":"x"}))
        .await;
    assert!(matches!(first, Outcome::Suspended { .. }));
    let gate = orchestrator
        .pending_requests(workflow_id)
        .await
        .unwrap()
        .remove(0);
    let other_workflow = uuid::Uuid::new_v4();
    orchestrator
        .accept_goal(other_workflow, json!({"goal":"other"}))
        .await
        .unwrap();
    let input = aether_core::GateDecisionInput::Option {
        option_id: "allow_once".into(),
        value: None,
        reason: None,
    };
    let rejected = orchestrator
        .resume_execution(
            other_workflow,
            "gate",
            gate.request.key.clone(),
            input.clone(),
        )
        .await;
    assert!(matches!(rejected, Outcome::Failed { .. }));
    assert_eq!(
        exec.load_gate(&gate.request.key)
            .await
            .unwrap()
            .unwrap()
            .state,
        aether_core::GateState::Open,
        "cross-workflow mismatch must be rejected before recording the decision"
    );
    let attempt = exec
        .load_attempt(&gate.request.key.attempt_id)
        .await
        .unwrap()
        .unwrap();
    let decision = gate
        .request
        .build_decision(
            &input,
            attempt.task_id.as_deref().unwrap(),
            attempt.context_id.as_deref().unwrap(),
        )
        .unwrap();
    exec.record_decision(gate.request.key, decision)
        .await
        .unwrap();
    let result = orchestrator.recover(workflow_id).await;
    assert!(
        matches!(result, Outcome::Success(ref value) if value["gate"]["answer"] == 42),
        "{result:?}"
    );
    assert_eq!(sends.load(Ordering::SeqCst), 2);
    let attempts = exec.list_attempts(&workflow_id.to_string()).await.unwrap();
    assert_eq!(
        attempts
            .iter()
            .filter(|a| matches!(&a.owner.scope, aether_core::AttemptScope::Node { node_id } if node_id == "gate"))
            .count(),
        1
    );
}

#[tokio::test]
async fn a2a_recovery_rejects_a_saved_decision_for_a_changed_remote_prompt() {
    let dag = json!({"nodes":[{"id":"gate","capability":"gate","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let sends = Arc::new(AtomicUsize::new(0));
    let send_count = sends.clone();
    let changed_prompt = Arc::new(AtomicBool::new(false));
    let prompt_changed = changed_prompt.clone();
    let worker = agent("gate", vec!["gate"], move |request| {
        if request["method"] == "SendMessage" {
            send_count.fetch_add(1, Ordering::SeqCst);
            json!({"task":{"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_SUBMITTED"}}})
        } else {
            if prompt_changed.load(Ordering::SeqCst) {
                json!({"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"different-prompt","role":"ROLE_AGENT","parts":[{"text":"A different question"}]}}})
            } else {
                json!({"id":"worker-task","contextId":"ctx","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"original-prompt","role":"ROLE_AGENT","parts":[{"text":"Original question"}]}}})
            }
        }
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(registry, exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    let first = orchestrator
        .submit_with_id(workflow_id, json!({"goal":"x"}))
        .await;
    assert!(matches!(first, Outcome::Suspended { .. }));
    let gate = orchestrator
        .pending_requests(workflow_id)
        .await
        .unwrap()
        .remove(0);
    let attempt = exec
        .load_attempt(&gate.request.key.attempt_id)
        .await
        .unwrap()
        .unwrap();
    let decision = gate
        .request
        .build_decision(
            &aether_core::GateDecisionInput::Text {
                text: "saved answer".into(),
            },
            attempt.task_id.as_deref().unwrap(),
            attempt.context_id.as_deref().unwrap(),
        )
        .unwrap();
    exec.record_decision(gate.request.key, decision)
        .await
        .unwrap();

    changed_prompt.store(true, Ordering::SeqCst);
    let result = orchestrator.recover(workflow_id).await;
    assert!(matches!(result, Outcome::Failed { .. }), "{result:?}");
    assert_eq!(
        sends.load(Ordering::SeqCst),
        1,
        "saved reply must not be sent to a changed prompt"
    );
}

#[tokio::test]
async fn a2a_programmatic_conditions_route_from_committed_local_output() {
    let router = agent("router", vec!["router"], |_| json!({"message":{"messageId":"r","role":"ROLE_AGENT","parts":[{"data":{"route":"yes"}}]}})).await;
    let hits = Arc::new(AtomicUsize::new(0));
    let hit = hits.clone();
    let yes = agent("yes", vec!["yes"], move |_| {
        hit.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"y","role":"ROLE_AGENT","parts":[{"text":"selected"}]}})
    })
    .await;
    let misses = Arc::new(AtomicUsize::new(0));
    let miss = misses.clone();
    let no = agent("no", vec!["no"], move |_| {
        miss.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"n","role":"ROLE_AGENT","parts":[{"text":"wrong"}]}})
    })
    .await;
    let (registry, exec) = stores();
    register(&registry, &router).await;
    register(&registry, &yes).await;
    register(&registry, &no).await;
    let dag = aether_core::DagSpec::parse(&json!({"nodes":[
        {"id":"router","capability":"router","depends_on":[]},
        {"id":"yes","capability":"yes","depends_on":["router"]},
        {"id":"no","capability":"no","depends_on":["router"]}
    ]}))
    .unwrap();
    let workflow = aether_core::ProgrammaticWorkflow::new(dag)
        .conditional("router", "yes", |output| output["route"] == "yes")
        .conditional("router", "no", |output| output["route"] == "no");
    let result = Orchestrator::new(registry, exec.clone())
        .submit_programmatic(uuid::Uuid::new_v4(), workflow, json!(null))
        .await;
    assert!(
        matches!(result, Outcome::Success(ref value) if value["yes"] == "selected"),
        "{result:?}"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(misses.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a2a_confirmed_remote_failure_retries_with_a_new_attempt_message_id() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let ids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen_ids = ids.clone();
    let worker = agent("worker", vec!["work"], move |request| {
        seen_ids.lock().unwrap().push(request["params"]["message"]["messageId"].as_str().unwrap().to_owned());
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            json!({"task":{"id":"failed-task","contextId":"ctx","status":{"state":"TASK_STATE_FAILED"}}})
        } else {
            json!({"message":{"messageId":"success","role":"ROLE_AGENT","parts":[{"text":"retried"}]}})
        }
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(registry, exec.clone()).with_node_policy(
        "work",
        aether_core::NodeExecutionPolicy {
            retries: 1,
            fallback_agent: None,
        },
    );
    let workflow_id = uuid::Uuid::new_v4();
    let outcome = orchestrator.submit_with_id(workflow_id, json!(null)).await;
    assert!(
        matches!(outcome, Outcome::Success(ref result) if result["work"] == "retried"),
        "{outcome:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    {
        let saved_ids = ids.lock().unwrap();
        assert_eq!(saved_ids.len(), 2);
        assert_ne!(saved_ids[0], saved_ids[1]);
    }
    assert_eq!(
        exec.list_attempts(&workflow_id.to_string())
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn a2a_protocol_uncertainty_stays_visible_and_is_not_retried() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let worker = agent("worker", vec!["work"], move |_| { count.fetch_add(1, Ordering::SeqCst); json!({"task":{"id":"ambiguous","contextId":"ctx","status":{"state":"TASK_STATE_UNRECOGNIZED"}}}) }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(registry, exec.clone()).with_node_policy(
        "work",
        aether_core::NodeExecutionPolicy {
            retries: 2,
            fallback_agent: None,
        },
    );
    let workflow_id = uuid::Uuid::new_v4();
    assert!(matches!(
        orchestrator.submit_with_id(workflow_id, json!(null)).await,
        Outcome::Failed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let attempts = exec.list_attempts(&workflow_id.to_string()).await.unwrap();
    assert_eq!(
        attempts.last().unwrap().delivery_state,
        aether_core::DeliveryState::DeliveryUnknown
    );
}

#[tokio::test]
async fn a2a_confirmed_failure_uses_configured_fallback_agent() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent(
        "planner",
        vec!["plan"],
        move |_| json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}}),
    )
    .await;
    let primary_calls = Arc::new(AtomicUsize::new(0));
    let primary_count = primary_calls.clone();
    let primary = agent("primary", vec!["work"], move |_| {
        primary_count.fetch_add(1, Ordering::SeqCst);
        json!({"task":{"id":"failed","contextId":"ctx","status":{"state":"TASK_STATE_FAILED"}}})
    })
    .await;
    let fallback_calls = Arc::new(AtomicUsize::new(0));
    let fallback_count = fallback_calls.clone();
    let fallback = agent("fallback", vec!["backup"], move |_| {
        fallback_count.fetch_add(1, Ordering::SeqCst);
        json!({"message":{"messageId":"ok","role":"ROLE_AGENT","parts":[{"text":"backup-result"}]}})
    })
    .await;
    let (registry, _) = stores();
    register(&registry, &planner).await;
    register(&registry, &primary).await;
    register(&registry, &fallback).await;
    let orchestrator = Orchestrator::new(registry, stores().1).with_node_policy(
        "work",
        aether_core::NodeExecutionPolicy {
            retries: 0,
            fallback_agent: Some("fallback".into()),
        },
    );
    let outcome = orchestrator.submit(json!(null)).await;
    assert!(
        matches!(outcome, Outcome::Success(ref value) if value["work"] == "backup-result"),
        "{outcome:?}"
    );
    assert_eq!(primary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(fallback_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a2a_recovery_activates_a_committed_planner_checkpoint() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let planner = agent("planner", vec!["plan"], |_| {
        json!({"message":{"messageId":"unused-planner","role":"ROLE_AGENT","parts":[{"data":null}]}})
    }).await;
    let worker = agent("worker", vec!["work"], |_| {
        json!({"message":{"messageId":"worker-output","role":"ROLE_AGENT","parts":[{"text":"done"}]}})
    }).await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let orchestrator = Orchestrator::new(registry.clone(), exec.clone());
    let workflow_id = uuid::Uuid::new_v4();
    orchestrator
        .accept_goal(workflow_id, json!({"goal":"recover"}))
        .await
        .unwrap();

    let driver = "checkpoint-driver";
    let now = chrono::Utc::now();
    assert!(exec
        .claim_execution(
            &workflow_id.to_string(),
            driver,
            &now.to_rfc3339(),
            &(now + chrono::Duration::minutes(2)).to_rfc3339(),
        )
        .await
        .unwrap());
    let target = registry.resolve(None, Some("plan")).await.unwrap();
    let mut outbound = Message::user(vec![Part::text("saved planner request")]);
    outbound.message_id = "saved-planner-message".into();
    let attempt = exec
        .begin_attempt(
            AttemptOwner {
                workflow_id: workflow_id.to_string(),
                driver_id: driver.into(),
                scope: AttemptScope::Planning,
            },
            target,
            SendMessageRequest::new(outbound),
        )
        .await
        .unwrap();
    exec.mark_potentially_sent(&attempt.attempt_id, driver)
        .await
        .unwrap();
    exec.mark_direct_result_accepted(&attempt.attempt_id, driver)
        .await
        .unwrap();
    exec.commit_output(&attempt.attempt_id, driver, dag)
        .await
        .unwrap();
    exec.release_execution(&workflow_id.to_string(), driver)
        .await
        .unwrap();

    let recovered = orchestrator.recover(workflow_id).await;
    assert!(
        matches!(recovered, Outcome::Success(ref value) if value["work"] == "done"),
        "{recovered:?}"
    );
}

#[tokio::test]
async fn a2a_recovery_reconciles_planner_task_at_its_saved_endpoint() {
    let dag = json!({"nodes":[{"id":"work","capability":"work","depends_on":[]}]});
    let polls = Arc::new(AtomicUsize::new(0));
    let poll_count = polls.clone();
    let planner = agent("planner", vec!["plan"], move |request| {
        if request["method"] == "SendMessage" {
            json!({"task":{"id":"saved-planner-task","contextId":"saved-context","status":{"state":"TASK_STATE_SUBMITTED"}}})
        } else if poll_count.fetch_add(1, Ordering::SeqCst) == 0 {
            json!({"id":"saved-planner-task","contextId":"saved-context","status":{"state":"TASK_STATE_INPUT_REQUIRED","message":{"messageId":"planner-question","role":"ROLE_AGENT","parts":[{"text":"waiting"}]}}})
        } else {
            json!({"id":"saved-planner-task","contextId":"saved-context","status":{"state":"TASK_STATE_COMPLETED"},"artifacts":[{"parts":[{"data":dag}]}]})
        }
    }).await;
    let worker = agent(
        "worker",
        vec!["work"],
        |_| json!({"message":{"messageId":"w","role":"ROLE_AGENT","parts":[{"text":"done"}]}}),
    )
    .await;
    let (registry, exec) = stores();
    register(&registry, &planner).await;
    register(&registry, &worker).await;
    let id = uuid::Uuid::new_v4();
    let first = Orchestrator::new(registry.clone(), exec.clone())
        .submit_with_id(id, json!({"goal":"x"}))
        .await;
    assert!(matches!(first, Outcome::Suspended { .. }));
    let restarted = Orchestrator::new(registry, exec.clone());
    let recovered = restarted.recover(id).await;
    assert!(
        matches!(recovered, Outcome::Success(ref output) if output["work"] == "done"),
        "{recovered:?}"
    );
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert!(restarted.pending_requests(id).await.unwrap().is_empty());
}

#[tokio::test]
async fn terminal_before_unsent_decision() {
    use aether_core::OutboxState;
    for (completed, sent_state) in [
        (false, OutboxState::Pending),
        (true, OutboxState::Pending),
        (true, OutboxState::PossiblySent),
        (true, OutboxState::DeliveryUnknown),
    ] {
        let dag = json!({"nodes":[
            {"id":"gate","capability":"gate","depends_on":[]},
            {"id":"consume","capability":"consume","depends_on":["gate"]}
        ]});
        let planner = agent("planner", vec!["plan"], move |_| {
            json!({"message":{"messageId":"p","role":"ROLE_AGENT","parts":[{"data":dag}]}})
        }).await;
        let terminal = Arc::new(AtomicBool::new(false));
        let ended = terminal.clone();
        let timeout = Arc::new(AtomicBool::new(false));
        let time_out = timeout.clone();
        let sends = Arc::new(AtomicUsize::new(0));
        let send_count = sends.clone();
        let worker = agent("gate", vec!["gate"], move |request| {
            if request["method"] == "SendMessage" {
                send_count.fetch_add(1, Ordering::SeqCst);
                json!({"task":{"id":"work","contextId":"ctx","status":{"state":"TASK_STATE_SUBMITTED"}}})
            } else if time_out.load(Ordering::SeqCst) {
                Value::Null
            } else if !ended.load(Ordering::SeqCst) {
                json!({"id":"work","contextId":"ctx","status":{"state":"TASK_STATE_INPUT_REQUIRED",
                    "message":{"messageId":"question-1","role":"ROLE_AGENT","parts":[{"text":"Proceed?"}]}}})
            } else if completed {
                json!({"id":"work","contextId":"ctx","status":{"state":"TASK_STATE_COMPLETED"},
                    "artifacts":[{"parts":[{"data":{"answer":42}}]}]})
            } else {
                json!({"id":"work","contextId":"ctx","status":{"state":"TASK_STATE_FAILED"}})
            }
        }).await;
        let consumed = Arc::new(AtomicUsize::new(0));
        let consume_calls = consumed.clone();
        let consumer = agent("consumer", vec!["consume"], move |_| {
            consume_calls.fetch_add(1, Ordering::SeqCst);
            json!({"message":{"messageId":"consumed","role":"ROLE_AGENT","parts":[{"text":"done"}]}})
        }).await;
        let (registry, exec) = stores();
        register(&registry, &planner).await;
        register(&registry, &worker).await;
        register(&registry, &consumer).await;
        let orchestrator = Orchestrator::new(registry, exec.clone());
        let workflow_id = uuid::Uuid::new_v4();
        let wid = workflow_id.to_string();
        assert!(matches!(
            orchestrator.submit_with_id(workflow_id, json!(null)).await,
            Outcome::Suspended { .. }
        ));
        let gate = orchestrator
            .pending_requests(workflow_id)
            .await
            .unwrap()
            .remove(0);
        let key = gate.request.key.clone();
        terminal.store(true, Ordering::SeqCst);
        let decision = gate
            .request
            .build_decision(
                &aether_core::GateDecisionInput::Text {
                    text: "continue".into(),
                },
                "work",
                "ctx",
            )
            .unwrap();
        exec.record_decision(key.clone(), decision.clone())
            .await
            .unwrap();

        if sent_state != OutboxState::Pending {
            let now = chrono::Utc::now();
            assert!(exec
                .claim_execution(
                    &wid,
                    "interrupted-driver",
                    &now.to_rfc3339(),
                    &(now + chrono::Duration::seconds(10)).to_rfc3339()
                )
                .await
                .unwrap());
            exec.mark_decision_potentially_sent(&key, "interrupted-driver")
                .await
                .unwrap();
            if sent_state == OutboxState::DeliveryUnknown {
                exec.mark_decision_delivery_unknown(&key, "interrupted-driver")
                    .await
                    .unwrap();
            }
            exec.release_execution(&wid, "interrupted-driver")
                .await
                .unwrap();
        } else {
            timeout.store(true, Ordering::SeqCst);
            let outcome = orchestrator.recover(workflow_id).await;
            assert!(matches!(outcome, Outcome::Failed { .. }));
            assert_eq!(exec.list_pending_outbox(&wid).await.unwrap().len(), 1);
            assert_eq!(
                exec.load_gate(&key).await.unwrap().unwrap().outbox_state,
                Some(OutboxState::Pending)
            );
            assert_eq!(
                exec.load_attempt(&key.attempt_id)
                    .await
                    .unwrap()
                    .unwrap()
                    .delivery_state,
                aether_core::DeliveryState::Accepted
            );
            timeout.store(false, Ordering::SeqCst);
        }

        for _ in 0..2 {
            let outcome = orchestrator.recover(workflow_id).await;
            if completed {
                assert!(
                    matches!(outcome, Outcome::Success(ref value) if value["consume"] == "done"),
                    "{outcome:?}"
                );
            } else {
                assert!(matches!(outcome, Outcome::Failed { .. }), "{outcome:?}");
            }
            let audit = exec.load_gate(&key).await.unwrap().unwrap();
            assert_eq!(audit.decision, Some(decision.clone()));
            let expected = if sent_state == OutboxState::Pending {
                OutboxState::Obsolete
            } else {
                OutboxState::Accepted
            };
            assert_eq!(audit.outbox_state, Some(expected));
            assert!(orchestrator
                .pending_requests(workflow_id)
                .await
                .unwrap()
                .is_empty());
            assert!(
                exec.list_pending_outbox(&wid).await.unwrap().is_empty(),
                "unsent decision remained queued"
            );
            let attempt = exec.load_attempt(&key.attempt_id).await.unwrap().unwrap();
            assert_eq!(attempt.delivery_state, aether_core::DeliveryState::Terminal);
            assert_eq!(attempt.output, completed.then(|| json!({"answer":42})));
            if !completed {
                assert_eq!(attempt.last_remote_state.as_deref(), Some("Failed"));
            }
        }
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        assert_eq!(consumed.load(Ordering::SeqCst), usize::from(completed));
    }
}
