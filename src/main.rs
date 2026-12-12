mod checks;
mod events;
mod history;
mod webhook;
use anyhow::{Context, Result, bail};
use clap::Parser;
use events::{EventSink, Normalizer};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use tracing::{info, warn};

#[derive(Parser)]
#[command(about = "Read-only T3 Code event logger")]
struct Config {
    #[arg(long, env = "T3_NOTIFY_SERVER_URL")]
    server_url: Option<String>,
    #[arg(long, env = "T3_NOTIFY_TOKEN", hide_env_values = true)]
    token: Option<String>,
    #[arg(long, env = "T3_NOTIFY_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    #[arg(long, env = "T3_NOTIFY_HOME")]
    home: Option<PathBuf>,
    #[arg(long)]
    dry_run: bool,
}
impl Config {
    fn endpoint(&self) -> Result<String> {
        let base = if let Some(url) = &self.server_url {
            url.clone()
        } else {
            let root = self
                .home
                .clone()
                .or_else(|| std::env::var_os("T3_HOME").map(PathBuf::from))
                .or_else(|| std::env::var_os("T3CODE_HOME").map(PathBuf::from));
            let dir = if let Some(root) = root {
                let root = if let Ok(rest) = root.strip_prefix("~") {
                    PathBuf::from(std::env::var("HOME")?).join(rest)
                } else {
                    root
                };
                if root.join("server-runtime.json").exists() || root.join("statev2.sqlite").exists()
                {
                    root
                } else {
                    root.join("userdata")
                }
            } else {
                let root = PathBuf::from(std::env::var("HOME")?).join(".t3");
                [root.join("userdata"), root.join("dev")]
                    .into_iter()
                    .find(|p| p.join("server-runtime.json").exists())
                    .unwrap_or_else(|| root.join("userdata"))
            };
            let runtime_path = dir.join("server-runtime.json");
            let runtime = match std::fs::read_to_string(&runtime_path) {
                Ok(runtime) => runtime,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    warn!(
                        "T3 runtime file missing; trying http://127.0.0.1:3773 (set --server-url for a custom port)"
                    );
                    return websocket_url("http://127.0.0.1:3773");
                }
                Err(error) => return Err(error).context("Cannot read T3 runtime file"),
            };
            let rt: Value = serde_json::from_str(&runtime).context("Invalid T3 runtime JSON")?;
            let host = match rt["host"].as_str().unwrap_or("127.0.0.1") {
                "0.0.0.0" | "::" => "127.0.0.1",
                h => h,
            };
            let host = if host.contains(':') {
                format!("[{host}]")
            } else {
                host.into()
            };
            format!(
                "http://{host}:{}",
                rt["port"].as_u64().context("Runtime missing port")?
            )
        };
        websocket_url(&base)
    }
    fn token(&self) -> Result<String> {
        let token =
            match &self.token {
                Some(t) => t.clone(),
                None => std::fs::read_to_string(self.token_file.as_ref().context(
                    "Set T3_NOTIFY_TOKEN or --token-file (T3 Tots token file supported)",
                )?)?,
            };
        if token.trim().is_empty() {
            bail!("Token must not be empty");
        }
        Ok(token.trim().into())
    }
}
fn websocket_url(base: &str) -> Result<String> {
    let mut url = url::Url::parse(base)?;
    let scheme = match url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        _ => bail!("Expected http(s) or ws(s) URL"),
    };
    url.set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("Invalid scheme"))?;
    if !url.username().is_empty() || url.password().is_some() {
        bail!("Use token authentication, not URL credentials");
    }
    url.set_path("/ws");
    url.set_query(Some("orchestrationProtocol=2"));
    url.set_fragment(None);
    Ok(url.into())
}
fn disconnect_reason(config: &Config, error: &anyhow::Error) -> String {
    let mut reason = format!("{error:#}");
    if let Ok(token) = config.token() {
        reason = reason.replace(&token, "[REDACTED]");
    }
    reason
}
fn connection_error(error: tokio_tungstenite::tungstenite::Error) -> anyhow::Error {
    use tokio_tungstenite::tungstenite::Error;
    match error {
        Error::Http(response) => {
            anyhow::anyhow!("WebSocket handshake rejected: HTTP {}", response.status())
        }
        Error::HttpFormat(_) => anyhow::anyhow!("Invalid WebSocket HTTP handshake"),
        other => anyhow::anyhow!("WebSocket connection failed: {other}"),
    }
}
#[cfg(test)]
async fn session(config: &Config, sink: &impl EventSink) -> Result<()> {
    live_session(config, sink, 0, 0, || {}).await
}
async fn live_session(
    config: &Config,
    sink: &impl EventSink,
    generation: u64,
    since: i64,
    alive: impl Fn(),
) -> Result<()> {
    let endpoint = config.endpoint()?;
    let mut request = endpoint.as_str().into_client_request()?;
    let mut authorization: reqwest::header::HeaderValue =
        format!("Bearer {}", config.token()?).parse()?;
    authorization.set_sensitive(true);
    request.headers_mut().insert("authorization", authorization);
    request
        .headers_mut()
        .insert("x-t3-orchestration-protocol", "2".parse()?);
    // Classify handshake failures without dumping response headers or bodies.
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(15), connect_async(request))
        .await?
        .map_err(connection_error)?;
    info!(
        generation,
        "Connected; subscribing to orchestration.subscribeShell"
    );
    ws.send(Message::Text(json!({"_tag":"Request","id":"shell","tag":"orchestration.subscribeShell","payload":{},"headers":[]}).to_string().into())).await?;
    let mut projection_base = url::Url::parse(&endpoint)?;
    let scheme = if projection_base.scheme() == "wss" {
        "https"
    } else {
        "http"
    };
    projection_base
        .set_scheme(scheme)
        .map_err(|_| anyhow::anyhow!("Invalid HTTP endpoint"))?;
    projection_base.set_query(None);
    let mut normalizer = Normalizer::default();
    let mut checks = checks::Checks::default();
    let mut projections = tokio::task::JoinSet::new();
    let permits = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()?;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
    let mut last = tokio::time::Instant::now();
    loop {
        tokio::select! {
            Some(result) = projections.join_next(), if !projections.is_empty() => {
                if let Ok((result_generation, thread, projection)) = result && result_generation == generation {
                    for event in normalizer.projection(&thread, &projection, since) { sink.handle(&event); }
                }
            }
            _ = heartbeat.tick() => {
                if last.elapsed() >= Duration::from_secs(75) { bail!("Heartbeat timeout"); }
                ws.send(Message::Text(json!({"_tag":"Ping"}).to_string().into())).await?;
            }
            message = ws.next() => {
                let message = message.context("Connection closed")??;
                last = tokio::time::Instant::now();
                if normalizer.snapshot_seen() { alive(); }
                let text = match message { Message::Text(t) => t, Message::Close(close) => bail!("Server closed connection: {close:?}"), Message::Ping(p) => { ws.send(Message::Pong(p)).await?; continue; }, _ => continue };
                let value: Value = match serde_json::from_str(&text) {
                    Ok(value) => value,
                    Err(error) => { warn!(error = %error, "Skipping invalid server JSON"); continue; }
                };
                let frames = match value { Value::Array(a) => a, v => vec![v] };
                for frame in frames {
                    match frame["_tag"].as_str() {
                        Some("Ping") => ws.send(Message::Text(json!({"_tag":"Pong"}).to_string().into())).await?,
                        Some("Exit") if frame["requestId"].as_str().is_some_and(|s|s.starts_with("checks-")) => {
                            if let Some(event)=checks.reply(&frame,&normalizer) {sink.handle(&event);}
                        }
                        Some("Exit" | "Defect") => bail!("Server ended subscription: {} (request {})", frame["_tag"], frame["requestId"]),
                        Some("Chunk") => {
                            ws.send(Message::Text(json!({"_tag":"Ack","requestId":frame["requestId"]}).to_string().into())).await?;
                            if let Some(values) = frame["values"].as_array() { for v in values {
                                if v["kind"] == "thread.updated" &&
                                    (!v["thread"].is_object() || v["thread"]["id"].as_str().is_none()) {
                                    warn!("Skipping malformed thread.updated item");
                                    continue;
                                }
                                if v["kind"] == "thread.updated" {
                                    let mut thread=v["thread"].clone();
                                    if v["location"] == "archive" {thread["pullRequests"]=json!([]);}
                                    for request in checks.requests(&thread) {ws.send(Message::Text(request.to_string().into())).await?;}
                                }
                                let full = v["kind"] == "snapshot" && !normalizer.snapshot_seen();
                                for event in normalizer.apply(v) { sink.handle(&event); }
                                let threads = if full { v["snapshot"]["threads"].as_array().cloned().unwrap_or_default() }
                                    else if v["kind"] == "thread.updated" && v["location"] != "archive" {vec![v["thread"].clone()]} else {vec![]};
                                for thread in threads {
                                    if let Some(id) = thread["id"].as_str() {
                                        let mut url = projection_base.clone();
                                        url.path_segments_mut().map_err(|_|anyhow::anyhow!("Invalid endpoint"))?.clear().extend(["api","orchestration","threads",id]);
                                        let client = client.clone(); let token = config.token()?; let permits = permits.clone();
                                        projections.spawn(async move {
                                            let _permit = permits.acquire_owned().await.expect("semaphore stays open");
                                            let projection = match client.get(url).bearer_auth(token).header("x-t3-orchestration-protocol","2").send().await {
                                                Ok(response) if response.status().is_success() => response.json::<Value>().await.ok().map(|v|v["projection"].clone()).unwrap_or(Value::Null),
                                                _ => Value::Null,
                                            };
                                            (generation,thread,projection)
                                        });
                                    }
                                }
                            } }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let config = Config::parse();
    config.token()?;
    let sink = history::DurableSink {
        sink: webhook::WebhookSink::load(config.dry_run)?,
        history: std::sync::Mutex::new(history::History::load(
            std::path::PathBuf::from(std::env::var("HOME")?).join(".t3-notify/events-state.json"),
        )?),
    };
    let mut generation = 0;
    let mut delay = 1;
    loop {
        generation += 1;
        let last_alive = sink.history.lock().unwrap().last_alive;
        let since = if last_alive > 0 {
            last_alive - 120
        } else {
            chrono::Utc::now().timestamp() - 120
        };
        let started = tokio::time::Instant::now();
        tokio::select! { _ = tokio::signal::ctrl_c() => { info!("Stopping"); return Ok(()); }, result = live_session(&config, &sink, generation, since, || sink.history.lock().unwrap().alive()) => { if let Err(error) = result { warn!(error = ?disconnect_reason(&config, &error), "Disconnected or unavailable; retrying"); } } }
        if started.elapsed() > Duration::from_secs(60) {
            delay = 1;
        }
        tokio::select! { _ = tokio::signal::ctrl_c() => return Ok(()), _ = tokio::time::sleep(Duration::from_millis(rand::random_range(delay * 750..=delay * 1000))) => {} }
        delay = (delay * 2).min(60);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn config(home: PathBuf) -> Config {
        Config {
            server_url: None,
            token: Some("test-secret".into()),
            token_file: None,
            home: Some(home),
            dry_run: true,
        }
    }
    #[test]
    fn missing_runtime_uses_default_and_existing_runtime_keeps_custom_port() {
        let dir = std::env::temp_dir().join(format!("t3-discovery-{}", rand::random::<u64>()));
        let config = config(dir.clone());
        // Regression: the running server can lack server-runtime.json entirely.
        assert_eq!(
            config.endpoint().unwrap(),
            "ws://127.0.0.1:3773/ws?orchestrationProtocol=2"
        );
        std::fs::create_dir_all(dir.join("userdata")).unwrap();
        let runtime = dir.join("userdata/server-runtime.json");
        std::fs::write(&runtime, r#"{"host":"0.0.0.0","port":4321}"#).unwrap();
        assert_eq!(
            config.endpoint().unwrap(),
            "ws://127.0.0.1:4321/ws?orchestrationProtocol=2"
        );
        std::fs::write(&runtime, "invalid").unwrap();
        assert!(
            config
                .endpoint()
                .unwrap_err()
                .to_string()
                .contains("Invalid T3 runtime JSON")
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn diagnostics_preserve_causes_without_auth_headers_or_token() {
        let response = tokio_tungstenite::tungstenite::http::Response::builder()
            .status(401)
            .header("authorization", "Bearer echoed-secret")
            .body(Some(b"echoed-secret".to_vec()))
            .unwrap();
        let error = connection_error(tokio_tungstenite::tungstenite::Error::Http(Box::new(
            response,
        )));
        assert_eq!(
            error.to_string(),
            "WebSocket handshake rejected: HTTP 401 Unauthorized"
        );
        let error = anyhow::anyhow!("cause test-secret").context("socket failure");
        let reason = disconnect_reason(&config(PathBuf::new()), &error);
        assert_eq!(reason, "socket failure: cause [REDACTED]");
    }
    #[test]
    fn urls() {
        assert_eq!(
            websocket_url("https://localhost:3000").unwrap(),
            "wss://localhost:3000/ws?orchestrationProtocol=2"
        );
        assert!(websocket_url("file:///tmp/test").is_err());
    }
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    #[tokio::test]
    async fn projection_keeps_connected_endpoint_when_runtime_file_disappears() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let dir = std::env::temp_dir().join(format!("t3-runtime-loss-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir).unwrap();
        let runtime = dir.join("server-runtime.json");
        std::fs::write(
            &runtime,
            json!({"host":"127.0.0.1","port":address.port()}).to_string(),
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
            ws.next().await.unwrap().unwrap();
            std::fs::remove_file(runtime).unwrap();
            ws.send(Message::Text(json!({"_tag":"Chunk","requestId":"shell","values":[
                {"kind":"snapshot","snapshot":{"threads":[]}},
                {"kind":"thread.updated","thread":{"id":"thread:subagent:74653b3bd3b0adb5","status":"running"}}
            ]}).to_string().into())).await.unwrap();
            // Projection must still use this server, despite the missing discovery file.
            let (mut http, _) = listener.accept().await.unwrap();
            let mut buffer = [0; 4096];
            let length = http.read(&mut buffer).await.unwrap();
            let request = std::str::from_utf8(&buffer[..length]).unwrap();
            assert!(request.starts_with("GET /api/orchestration/threads/"));
            assert!(request.contains("74653b3bd3b0adb5"));
            http.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 17\r\nConnection: close\r\n\r\n{\"projection\":{}}").await.unwrap();
            ws.close(None).await.unwrap();
        });
        struct Ignore;
        impl EventSink for Ignore {
            fn handle(&self, _: &events::Event) {}
        }
        let config = Config {
            server_url: None,
            token: Some("test-token".into()),
            token_file: None,
            home: Some(dir.clone()),
            dry_run: true,
        };
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            let error = session(&config, &Ignore).await.unwrap_err();
            assert!(error.to_string().contains("Server closed connection"));
            server.await.unwrap();
        })
        .await;
        std::fs::remove_dir_all(dir).unwrap();
        result.unwrap();
    }
    #[tokio::test]
    #[allow(clippy::result_large_err)] // Tungstenite handshake callback fixes this error type.
    async fn subscribes_acknowledges_and_answers_ping() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_hdr_async(
                socket,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, response| {
                    assert_eq!(req.headers()["authorization"], "Bearer test-token");
                    assert_eq!(req.headers()["x-t3-orchestration-protocol"], "2");
                    assert_eq!(req.uri().to_string(), "/ws?orchestrationProtocol=2");
                    Ok(response)
                },
            )
            .await
            .unwrap();
            let request = ws.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&request).unwrap();
            assert_eq!(request["tag"], "orchestration.subscribeShell");
            ws.send(Message::Text(json!([{ "_tag":"Ping" }, {"_tag":"Chunk","requestId":"shell","values":[{"kind":"snapshot","snapshot":{"threads":[]}}]}]).to_string().into())).await.unwrap();
            ws.send(Message::Text("{invalid JSON".into()))
                .await
                .unwrap();
            ws.send(Message::Text(json!({"_tag":"Chunk","requestId":"shell","values":[
                {"kind":"thread.updated","location":"archive","thread":[]},
                {"kind":"thread.updated","thread":{"id":"thread:subagent:74653b3bd3b0adb5","title":"/root/review_ci_fix","relationshipToParent":"subagent","parentThreadId":"parent","status":"running","futureField":{"a":1}}},
                {"kind":"future.event","threadId":"thread:subagent:74653b3bd3b0adb5","newShape":[1,2]},
                {"kind":"snapshot","snapshot":{"threads":[]}},
                {"kind":"thread.updated","thread":{"id":"test-thread","status":"running","activeRunId":"test-run"}},
                {"kind":"snapshot","snapshot":{"threads":[]}},
                {"kind":"thread.updated","thread":{"id":"test-thread","status":"completed","latestRunId":"test-run"}}
            ]}).to_string().into())).await.unwrap();
            let mut ack = false;
            let mut pong = false;
            while !(ack && pong) {
                let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
                let frame: Value = serde_json::from_str(&text).unwrap();
                ack |= frame["_tag"] == "Ack" && frame["requestId"] == "shell";
                pong |= frame["_tag"] == "Pong";
            }
            ws.close(None).await.unwrap();
        });
        let config = Config {
            server_url: Some(format!("http://{address}")),
            token: Some("test-token".into()),
            token_file: None,
            home: None,
            dry_run: false,
        };
        struct Recording(std::sync::Mutex<Vec<String>>);
        impl EventSink for Recording {
            fn handle(&self, e: &events::Event) {
                self.0.lock().unwrap().push(e.kind.clone());
            }
        }
        let recording = Recording(std::sync::Mutex::new(Vec::new()));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), session(&config, &recording))
                .await
                .unwrap()
                .is_err()
        );
        server.await.unwrap();
        let events = recording.0.lock().unwrap();
        assert_eq!(
            events.iter().filter(|e| e.as_str() == "snapshot").count(),
            1
        );
        assert!(events.iter().any(|e| e == "run.status.changed"));
        assert!(events.iter().any(|e| e == "thread.created"));
        assert!(events.iter().any(|e| e == "future.event"));
    }
}

#[cfg(test)]
mod reconnect_tests {
    use super::*;
    #[tokio::test]
    async fn fake_server_resnapshots_and_reconnects_emit_one_end() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let socket = loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut prefix = [0; 16];
                    let count = socket.peek(&mut prefix).await.unwrap();
                    if prefix[..count].starts_with(b"GET /ws?") {
                        break socket;
                    }
                    use tokio::io::AsyncWriteExt;
                    socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                };
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                let first = ws.next().await.unwrap().unwrap().into_text().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&first).unwrap()["tag"],
                    "orchestration.subscribeShell"
                );
                for item in [
                    json!({"kind":"snapshot","snapshot":{"threads":[{"id":"t","status":"running","activeRunId":"r"}]}}),
                    json!({"kind":"snapshot","snapshot":{"threads":[]}}),
                    json!({"kind":"thread.updated","thread":{"id":"t","status":"completed","latestRunId":"r"}}),
                    json!({"kind":"snapshot","snapshot":{"threads":[]}}),
                    json!({"kind":"thread.updated","thread":{"id":"t","status":"completed","latestRunId":"r"}}),
                ] {
                    ws.send(Message::Text(
                        json!({"_tag":"Chunk","requestId":"shell","values":[item]})
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    loop {
                        let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
                        let frame: Value = serde_json::from_str(&frame).unwrap();
                        assert_ne!(frame["_tag"], "Request", "Only one subscription is allowed");
                        if frame["_tag"] == "Ack" {
                            break;
                        }
                    }
                }
                ws.send(Message::Text(json!({"_tag":"Exit"}).to_string().into()))
                    .await
                    .unwrap();
            }
        });
        struct Recording(std::sync::Mutex<usize>);
        impl EventSink for Recording {
            fn handle(&self, e: &events::Event) {
                if e.kind == "run.status.changed" && e.payload["new_status"] == "completed" {
                    *self.0.lock().unwrap() += 1;
                }
            }
        }
        let path =
            std::env::temp_dir().join(format!("t3-reconnect-{}.json", rand::random::<u64>()));
        let config = Config {
            server_url: Some(format!("http://{address}")),
            token: Some("test-token".into()),
            token_file: None,
            home: None,
            dry_run: false,
        };
        let mut count = 0;
        for generation in 1..=2 {
            let sink = history::DurableSink {
                sink: Recording(std::sync::Mutex::new(0)),
                history: std::sync::Mutex::new(history::History::load(path.clone()).unwrap()),
            };
            assert!(
                tokio::time::timeout(
                    Duration::from_secs(1),
                    live_session(&config, &sink, generation, 0, || {})
                )
                .await
                .unwrap()
                .is_err()
            );
            count += *sink.sink.0.lock().unwrap();
        }
        server.await.unwrap();
        assert_eq!(count, 1);
        std::fs::remove_file(path).unwrap();
    }
}
