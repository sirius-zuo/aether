use aether_core::{
    CardRegistry, DagSpec, ExecutionStore, NodeExecutionPolicy, Orchestrator, ProgrammaticWorkflow,
};
use axum::{
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::net::TcpListener;

pub fn driver(registry: CardRegistry, store: ExecutionStore, token: &str) -> Orchestrator {
    Orchestrator::new(registry, store)
        .with_credentials(HashMap::from([("workflow".into(), token.into())]))
        .with_node_policy(
            "review",
            NodeExecutionPolicy {
                retries: 0,
                fallback_agent: None,
            },
        )
}

pub fn mixed_dag(review: &str) -> ProgrammaticWorkflow {
    ProgrammaticWorkflow::new(
        DagSpec::parse(&json!({"nodes":[
            {"id":"produce","agent":"Native producer","depends_on":[]},
            {"id":"review","agent":review,"depends_on":["produce"]},
            {"id":"consume","agent":"Native consumer","depends_on":["review"]}
        ]}))
        .unwrap(),
    )
}

pub async fn native_inputs(registry: &CardRegistry) -> (Native, Native, Arc<Mutex<Vec<Value>>>) {
    let producer = native(registry, "Native producer", |_| {
        direct(
            "producer",
            json!({"data":{"change":"add a boundary check","path":"demo.txt"}}),
        )
    })
    .await;
    let downstream = Arc::new(Mutex::new(Vec::new()));
    let received = downstream.clone();
    let consumer = native(registry, "Native consumer", move |request| {
        received
            .lock()
            .unwrap()
            .push(request["params"]["message"]["parts"].clone());
        direct("consumer", json!({"text":"handoff received"}))
    })
    .await;
    (producer, consumer, downstream)
}

pub fn direct(id: &str, part: Value) -> Value {
    json!({"message":{"messageId":id,"role":"ROLE_AGENT","parts":[part]}})
}

pub struct Native(tokio::task::JoinHandle<()>);

impl Drop for Native {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn native(
    registry: &CardRegistry,
    name: &'static str,
    handler: impl Fn(Value) -> Value + Send + Sync + 'static,
) -> Native {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let card = json!({"name":name,"defaultInputModes":["application/json"],
        "defaultOutputModes":["application/json","text/plain"],
        "supportedInterfaces":[{"url":format!("{origin}/a2a"),"protocolBinding":"JSONRPC","protocolVersion":"1.0"}]});
    let handler = Arc::new(handler);
    let app = Router::new()
        .route(
            "/card",
            get(move || {
                let card = card.clone();
                async move { Json(card) }
            }),
        )
        .route(
            "/a2a",
            post(move |Json(request): Json<Value>| {
                let handler = handler.clone();
                async move {
                    let id = request["id"].clone();
                    Json(json!({"jsonrpc":"2.0","id":id,"result":handler(request)}))
                }
            }),
        );
    let server = Native(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap()
    }));
    registry
        .register_or_refresh(&format!("{origin}/card"))
        .await
        .unwrap();
    server
}
