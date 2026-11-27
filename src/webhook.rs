use crate::events::{Event, EventSink, TerminalSink};
use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use std::{collections::HashSet, path::PathBuf, time::Duration};
use tokio::sync::mpsc;

pub struct WebhookSink {
    queue: Option<mpsc::Sender<Value>>,
    statuses: HashSet<String>,
}
fn payload(e: &Event) -> Option<Value> {
    if e.kind != "run.status.changed" {
        return None;
    }
    Some(
        json!({"event":e.kind,"thread_id":e.thread_id,"title":e.title,
        "project_id":e.project_id,"project":e.project,"timestamp":e.timestamp,
        "old_status":e.payload["old_status"],"new_status":e.payload["new_status"],
        "run_id":e.payload["run_id"],"summary":e.summary}),
    )
}
fn key(v: &Value) -> Option<(String, String)> {
    Some((
        v["thread_id"].as_str()?.into(),
        match v["run_id"].as_str() {
            Some(run) => format!("run:{}", json!([run, v["new_status"]])),
            None => format!("fallback:{}", json!([v["new_status"], v["timestamp"]])),
        },
    ))
}
fn normalize_auth(value: &str) -> &str {
    let value = value.trim();
    if value
        .get(..14)
        .is_some_and(|p| p.eq_ignore_ascii_case("Authorization:"))
    {
        value[14..].trim()
    } else {
        value
    }
}
fn error_kind(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        "timeout"
    } else if error.is_decode() {
        "decode"
    } else if error.is_connect() {
        // Inspect the source only for classification; never emit its text/URL.
        use std::error::Error;
        let mut source = error.source();
        while let Some(e) = source {
            let text = e.to_string().to_ascii_lowercase();
            if ["tls", "certificate", "cert", "ssl"]
                .iter()
                .any(|s| text.contains(s))
            {
                return "tls";
            }
            source = e.source();
        }
        "connect"
    } else if error.is_body() {
        "body"
    } else if error.is_builder() {
        "builder"
    } else if error.is_redirect() {
        "redirect"
    } else if error.is_request() {
        "request"
    } else {
        "other"
    }
}
fn safe_excerpt(body: &str, auth: &str, url: &reqwest::Url) -> String {
    let mut text = body.to_owned();
    for secret in [
        auth,
        auth.split_once(' ').map(|(_, v)| v).unwrap_or(auth),
        url.query().unwrap_or(""),
    ] {
        if !secret.is_empty() {
            text = text.replace(secret, "[REDACTED]");
        }
    }
    // A response may echo a URL, including a query unrelated to our destination.
    let mut clean = String::new();
    let mut in_query = false;
    for c in text.chars() {
        if c == '?' {
            clean.push_str("?[REDACTED]");
            in_query = true;
        } else if in_query {
            if c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>') {
                in_query = false;
                clean.push(c);
            }
        } else {
            clean.push(c);
        }
    }
    clean.chars().take(200).collect()
}
impl WebhookSink {
    pub fn load(dry_run: bool) -> Result<Self> {
        let path = std::env::var_os("HOME")
            .map(PathBuf::from)
            .context("HOME unavailable")?
            .join(".t3-notify/webhook.json");
        let file: Value = if path.exists() {
            let f = std::fs::File::open(&path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if f.metadata()?.permissions().mode() & 0o777 != 0o600 {
                    bail!("Webhook config must have permissions 0600");
                }
            }
            serde_json::from_reader(f)
                .map_err(|_| anyhow::anyhow!("Invalid webhook config JSON"))?
        } else {
            json!({})
        };
        let url = std::env::var("T3_NOTIFY_WEBHOOK_URL")
            .ok()
            .or_else(|| file["url"].as_str().map(str::to_owned));
        let auth = std::env::var("T3_NOTIFY_WEBHOOK_AUTH")
            .ok()
            .or_else(|| file["auth"].as_str().map(str::to_owned));
        let statuses: HashSet<String> = if let Ok(s) = std::env::var("T3_NOTIFY_WEBHOOK_STATUSES") {
            s.split(',')
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect()
        } else if let Some(a) = file["statuses"].as_array() {
            a.iter()
                .filter_map(|s| s.as_str().map(str::to_owned))
                .collect()
        } else {
            ["completed".into()].into()
        };
        let (tx, mut rx) = mpsc::channel::<Value>(256);
        if !dry_run && url.is_none() {
            return Ok(Self {
                queue: None,
                statuses,
            });
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let destination = if dry_run {
            None
        } else {
            let parsed = reqwest::Url::parse(url.as_deref().unwrap())
                .map_err(|_| anyhow::anyhow!("Invalid webhook URL"))?;
            if !matches!(parsed.scheme(), "http" | "https")
                || !parsed.username().is_empty()
                || parsed.password().is_some()
            {
                bail!("Invalid webhook URL scheme or credentials");
            }
            let mut header = reqwest::header::HeaderValue::from_str(normalize_auth(
                auth.as_deref()
                    .context("Set T3_NOTIFY_WEBHOOK_AUTH or config auth")?,
            ))
            .map_err(|_| anyhow::anyhow!("Invalid webhook Authorization header"))?;
            header.set_sensitive(true);
            Some((parsed, header))
        };
        tokio::spawn(async move {
            let mut sent = HashSet::new();
            while let Some(v) = rx.recv().await {
                let Some(k) = key(&v) else {
                    tracing::warn!("Skipping webhook event without thread identity");
                    continue;
                };
                if sent.contains(&k) {
                    continue;
                }
                if dry_run {
                    println!("{}", v);
                    sent.insert(k);
                    continue;
                }
                let (url, auth) = destination.as_ref().unwrap();
                for attempt in 0..5 {
                    let result = client
                        .post(url.clone())
                        .header(reqwest::header::AUTHORIZATION, auth.clone())
                        .header(reqwest::header::CONTENT_TYPE, "application/json")
                        .json(&v)
                        .send()
                        .await;
                    let retry = match result {
                        Ok(mut response) => {
                            let status = response.status();
                            if status.is_success() {
                                sent.insert(k.clone());
                                break;
                            }
                            // Read a bounded prefix so an error response cannot allocate unbounded memory.
                            let mut bytes = Vec::new();
                            let mut kind = "http";
                            while bytes.len() < 4096 {
                                match response.chunk().await {
                                    Ok(Some(chunk)) => {
                                        let count = chunk.len().min(4096 - bytes.len());
                                        bytes.extend_from_slice(&chunk[..count]);
                                    }
                                    Ok(None) => break,
                                    Err(e) => {
                                        kind = error_kind(&e);
                                        break;
                                    }
                                }
                            }
                            let body = safe_excerpt(
                                &String::from_utf8_lossy(&bytes),
                                auth.to_str().unwrap_or(""),
                                url,
                            );
                            tracing::warn!(attempt = attempt + 1, status = status.as_u16(), error_kind = kind,
                                host = ?url.host_str(), path = ?url.path(), body = ?body, "Webhook delivery failed");
                            !status.is_client_error() || status.as_u16() == 429
                        }
                        Err(e) => {
                            tracing::warn!(attempt = attempt + 1, error_kind = error_kind(&e),
                                host = ?url.host_str(), path = ?url.path(), "Webhook delivery failed (no HTTP response)");
                            true
                        }
                    };
                    if !retry {
                        break;
                    }
                    if attempt < 4 {
                        tokio::time::sleep(Duration::from_secs(1 << attempt)).await;
                    }
                }
            }
        });
        Ok(Self {
            queue: Some(tx),
            statuses,
        })
    }
    fn accepts(&self, v: &Value) -> bool {
        v["new_status"]
            .as_str()
            .is_some_and(|s| self.statuses.contains(s))
    }
}
impl EventSink for WebhookSink {
    fn handle(&self, event: &Event) {
        TerminalSink.handle(event);
        if let Some(v) = payload(event)
            && self.accepts(&v)
            && let Some(queue) = &self.queue
            && queue.try_send(v).is_err()
        {
            tracing::warn!("Webhook queue full; event dropped");
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shape_filter_and_dedupe() {
        let e = Event {
            kind: "run.status.changed".into(),
            thread_id: Some("t".into()),
            title: Some("Title".into()),
            project_id: None,
            project: None,
            timestamp: None,
            summary: "done".into(),
            payload: json!({"old_status":"running","new_status":"completed","run_id":"r"}),
        };
        let v = payload(&e).unwrap();
        assert_eq!(
            v,
            json!({"event":"run.status.changed","thread_id":"t","title":"Title","project_id":null,"project":null,"timestamp":null,"old_status":"running","new_status":"completed","run_id":"r","summary":"done"})
        );
        let sink = WebhookSink {
            queue: None,
            statuses: ["completed".into()].into(),
        };
        assert!(sink.accepts(&v));
        assert!(!sink.accepts(&json!({"new_status":"failed"})));
        let mut seen = HashSet::new();
        assert!(seen.insert(key(&v).unwrap()));
        assert!(!seen.insert(key(&v).unwrap()));
        assert!(key(&json!({})).is_none());
    }
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    use crate::events::Normalizer;
    #[test]
    fn completion_without_run_is_delivered_once() {
        let mut n = Normalizer::default();
        n.apply(&json!({"kind":"snapshot","snapshot":{"threads":[{"id":"t","status":"waiting"}]}}));
        let events = n.apply(&json!({"kind":"thread.updated","timestamp":"2026-11-16T00:00:00Z","thread":{"id":"t","status":"completed"}}));
        let e = events
            .iter()
            .find(|e| e.kind == "run.status.changed")
            .unwrap();
        let v = payload(e).unwrap();
        assert_eq!(v["run_id"], Value::Null);
        let sink = WebhookSink {
            queue: None,
            statuses: ["completed".into()].into(),
        };
        let mut sent = HashSet::new();
        let mut deliveries = Vec::new();
        for _ in 0..2 {
            if sink.accepts(&v) && sent.insert(key(&v).unwrap()) {
                deliveries.push(v.clone());
            }
        }
        assert_eq!(deliveries.len(), 1);
        let mut later = v.clone();
        later["timestamp"] = json!("2026-11-16T01:00:00Z");
        assert_ne!(key(&v), key(&later));
    }
    #[test]
    fn recovers_latest_run_from_snapshot() {
        for field in ["latestRunId", "activeRunId"] {
            let mut n = Normalizer::default();
            let mut thread = json!({"id":"t","status":"waiting"});
            thread[field] = json!("run-1");
            n.apply(&json!({"kind":"snapshot","snapshot":{"threads":[thread]}}));
            let events =
                n.apply(&json!({"kind":"thread.updated","thread":{"id":"t","status":"completed"}}));
            let e = events
                .iter()
                .find(|e| e.kind == "run.status.changed")
                .unwrap();
            assert_eq!(payload(e).unwrap()["run_id"], "run-1");
        }
    }
}

#[cfg(test)]
mod diagnostic_tests {
    use super::*;
    #[test]
    fn trims_auth_prefix() {
        assert_eq!(
            normalize_auth(" \n aUtHoRiZaTiOn: Bearer test-value \r\n"),
            "Bearer test-value"
        );
        assert_eq!(normalize_auth("  Bearer test-value\n"), "Bearer test-value");
        assert_eq!(normalize_auth("Authorization:\n"), "");
    }
    #[test]
    fn redacts_body() {
        let url = reqwest::Url::parse("https://example.invalid/hook?private=value").unwrap();
        let excerpt = safe_excerpt(
            "Bearer test-value https://example.invalid/hook?private=value",
            "Bearer test-value",
            &url,
        );
        assert!(!excerpt.contains("test-value"));
        assert!(!excerpt.contains("private=value"));
        assert!(safe_excerpt(&"x".repeat(300), "", &url).chars().count() == 200);
    }
}
