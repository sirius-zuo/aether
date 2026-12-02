use serde_json::Value;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

pub struct Proxy {
    pub dropped: oneshot::Receiver<Value>,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub fn proxy(listener: TcpListener, backend: String, approval: bool) -> Proxy {
    let drop_next = Arc::new(AtomicBool::new(true));
    let (record, dropped) = oneshot::channel();
    let record = Arc::new(std::sync::Mutex::new(Some(record)));
    let worker = tokio::spawn(async move {
        let http = reqwest::Client::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let backend = backend.clone();
            let drop_next = drop_next.clone();
            let http = http.clone();
            let record = record.clone();
            tokio::spawn(async move {
                if let Some(receipt) = forward(stream, &backend, &http, approval, &drop_next)
                    .await
                    .unwrap()
                {
                    if let Some(record) = record.lock().unwrap().take() {
                        let _ = record.send(receipt);
                    }
                }
            });
        }
    });
    Proxy { dropped, worker }
}

async fn forward(
    mut socket: TcpStream,
    backend: &str,
    http: &reqwest::Client,
    approval: bool,
    drop_next: &AtomicBool,
) -> Result<Option<Value>, Box<dyn std::error::Error + Send + Sync>> {
    let mut buffer = Vec::new();
    let (header_end, length, mut request) = loop {
        if let Some(index) = buffer.windows(4).position(|chunk| chunk == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&buffer[..index])?;
            let mut lines = headers.split("\r\n");
            let mut start = lines.next().ok_or("missing request")?.split_whitespace();
            let method =
                reqwest::Method::from_bytes(start.next().ok_or("missing method")?.as_bytes())?;
            let path = start.next().ok_or("missing path")?;
            let mut request = http.request(method, format!("{backend}{path}"));
            let mut length = 0;
            for line in lines {
                let (key, value) = line.split_once(':').ok_or("invalid header")?;
                match key.to_ascii_lowercase().as_str() {
                    "content-length" => length = value.trim().parse::<usize>()?,
                    "authorization" | "content-type" | "a2a-version" => {
                        request = request.header(key, value.trim())
                    }
                    _ => {}
                }
            }
            break (index + 4, length, request);
        }
        if buffer.len() > 64 * 1024 || socket.read_buf(&mut buffer).await? == 0 {
            return Ok(None);
        }
    };
    while buffer.len() < header_end + length {
        if socket.read_buf(&mut buffer).await? == 0 {
            return Ok(None);
        }
    }
    let input = &buffer[header_end..header_end + length];
    let drop_candidate = serde_json::from_slice::<Value>(input)
        .ok()
        .is_some_and(|value| {
            value["method"] == "SendMessage"
                && value["params"]["message"]["taskId"].is_string() == approval
        });
    if length > 0 {
        request = request.body(input.to_vec());
    }
    let upstream = request.send().await?;
    let status = upstream.status();
    let body = upstream.bytes().await?;
    if drop_candidate && status.is_success() {
        let response: Value = serde_json::from_slice(&body)?;
        if response["result"]["task"]["id"].is_string() && drop_next.swap(false, Ordering::SeqCst) {
            socket.shutdown().await?;
            return Ok(Some(response["result"]["task"].clone()));
        }
    }
    let header = format!("HTTP/1.1 {}\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n", status, body.len());
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(&body).await?;
    socket.shutdown().await?;
    Ok(None)
}
