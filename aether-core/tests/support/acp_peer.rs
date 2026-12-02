use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Callback, ErrorResponse, Request, Response},
        Message,
    },
};

pub struct FixtureHandshake;

impl Callback for FixtureHandshake {
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        assert_eq!(request.uri().path(), "/acp");
        assert_eq!(
            request.headers()["authorization"],
            "Bearer fixture-attachment"
        );
        Ok(response)
    }
}

pub struct Peer {
    pub url: String,
    pub requests: mpsc::UnboundedReceiver<Value>,
    pub send: mpsc::UnboundedSender<Value>,
    worker: JoinHandle<()>,
}

impl Peer {
    pub fn disconnect(&self) {
        self.worker.abort();
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub async fn peer(name: &'static str) -> Peer {
    peer_with_session_barrier(name, false).await
}

pub async fn peer_with_session_barrier(name: &'static str, hold_new: bool) -> Peer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    peer_on(listener, name, hold_new)
}

pub fn peer_on(listener: TcpListener, name: &'static str, hold_new: bool) -> Peer {
    run_peer(listener, name, hold_new, false)
}

pub async fn peer_with_blocked_callback_read(name: &'static str) -> Peer {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    run_peer(socket.listen(1).unwrap(), name, false, true)
}

fn run_peer(listener: TcpListener, name: &'static str, hold_new: bool, stop_reading: bool) -> Peer {
    let url = format!("ws://{}/acp", listener.local_addr().unwrap());
    let (observed, requests) = mpsc::unbounded_channel();
    let (send, mut outgoing) = mpsc::unbounded_channel::<Value>();
    let worker = tokio::spawn(async move {
        let (connection, _) = listener.accept().await.unwrap();
        let mut ws = accept_hdr_async(connection, FixtureHandshake)
            .await
            .unwrap();
        let mut sessions = 0;
        loop {
            let result = tokio::select! {
                message = outgoing.recv() => {
                    match message {
                        Some(message) => {
                            let permission = message["method"] == "session/request_permission";
                            let sent = ws.send(Message::Text(message.to_string())).await;
                            if stop_reading && permission && sent.is_ok() {
                                std::future::pending::<()>().await;
                            }
                            sent
                        },
                        None => break,
                    }
                }
                message = ws.next() => {
                    let Some(Ok(Message::Text(message))) = message else { break };
                    let request: Value = serde_json::from_str(&message).unwrap();
                    if observed.send(request.clone()).is_err() {
                        break;
                    }
                    let result = match request["method"].as_str() {
                        Some("initialize") => json!({"protocolVersion":1,"agentInfo":{"name":name,"version":"fixture"},"agentCapabilities":{"loadSession":true}}),
                        Some("session/new") if !hold_new => {
                            sessions += 1;
                            json!({"sessionId":format!("{name}-{sessions}")})
                        }
                        Some("session/load") => json!({}),
                        _ => continue,
                    };
                    ws.send(Message::Text(json!({"jsonrpc":"2.0","id":request["id"],"result":result}).to_string())).await
                }
            };
            if result.is_err() {
                break;
            }
        }
    });
    Peer {
        url,
        requests,
        send,
        worker,
    }
}

pub fn update(session: &str, update: Value) -> Value {
    json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":session,"update":update}})
}

pub fn stop(request: &Value, reason: &str) -> Value {
    json!({"jsonrpc":"2.0","id":request["id"],"result":{"stopReason":reason}})
}
