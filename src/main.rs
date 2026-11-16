mod events;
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
                    .context("No T3 runtime found; open T3 Code or set --server-url")?
            };
            let rt: Value =
                serde_json::from_str(&std::fs::read_to_string(dir.join("server-runtime.json"))?)?;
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
async fn session(config: &Config, sink: &impl EventSink) -> Result<()> {
    let mut request = config.endpoint()?.into_client_request()?;
    request.headers_mut().insert(
        "authorization",
        format!("Bearer {}", config.token()?).parse()?,
    );
    request
        .headers_mut()
        .insert("x-t3-orchestration-protocol", "2".parse()?);
    // Do not log request/errors: websocket errors may contain authenticated URLs/headers.
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(15), connect_async(request))
        .await?
        .map_err(|_| anyhow::anyhow!("Connection failed (check server and token)"))?;
    info!("Connected; subscribing to orchestration.subscribeShell");
    ws.send(Message::Text(json!({"_tag":"Request","id":"shell","tag":"orchestration.subscribeShell","payload":{},"headers":[]}).to_string().into())).await?;
    let mut normalizer = Normalizer::default();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(25));
    let mut last = tokio::time::Instant::now();
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                if last.elapsed() > Duration::from_secs(75) { bail!("Heartbeat timeout"); }
                ws.send(Message::Text(json!({"_tag":"Ping"}).to_string().into())).await?;
            }
            message = ws.next() => {
                let message = message.context("Connection closed")??;
                last = tokio::time::Instant::now();
                let text = match message { Message::Text(t) => t, Message::Close(_) => bail!("Server closed connection"), Message::Ping(p) => { ws.send(Message::Pong(p)).await?; continue; }, _ => continue };
                let value: Value = serde_json::from_str(&text).context("Invalid server JSON")?;
                let frames = match value { Value::Array(a) => a, v => vec![v] };
                for frame in frames {
                    match frame["_tag"].as_str() {
                        Some("Ping") => ws.send(Message::Text(json!({"_tag":"Pong"}).to_string().into())).await?,
                        Some("Exit" | "Defect") => bail!("Server ended subscription (check protocol/token compatibility)"),
                        Some("Chunk") => {
                            ws.send(Message::Text(json!({"_tag":"Ack","requestId":frame["requestId"]}).to_string().into())).await?;
                            if let Some(values) = frame["values"].as_array() { for v in values { for event in normalizer.apply(v) { sink.handle(&event); } } }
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
    let sink = webhook::WebhookSink::load(config.dry_run)?;
    let mut delay = 1;
    loop {
        let started = tokio::time::Instant::now();
        tokio::select! { _ = tokio::signal::ctrl_c() => { info!("Stopping"); return Ok(()); }, result = session(&config, &sink) => { if result.is_err() { warn!("Disconnected or unavailable; retrying (check server, token, and protocol compatibility)"); } } }
        if started.elapsed() > Duration::from_secs(60) {
            delay = 1;
        }
        tokio::select! { _ = tokio::signal::ctrl_c() => return Ok(()), _ = tokio::time::sleep(Duration::from_secs(delay)) => {} }
        delay = (delay * 2).min(30);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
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
        assert!(
            tokio::time::timeout(
                Duration::from_secs(5),
                session(&config, &events::TerminalSink)
            )
            .await
            .unwrap()
            .is_err()
        );
        server.await.unwrap();
    }
}
