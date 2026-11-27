//! Persist only dedupe identities and the connected-session watermark, never payloads.
use crate::events::{Event, EventSink, TerminalSink};
use anyhow::Result;
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::PathBuf, sync::Mutex};

#[derive(Default)]
pub struct History {
    pub last_alive: i64,
    seen: BTreeMap<String, i64>,
    input_active: BTreeMap<String, String>,
    path: Option<PathBuf>,
}
impl History {
    pub fn load(path: PathBuf) -> Result<Self> {
        let mut state = Self {
            path: Some(path.clone()),
            ..Self::default()
        };
        match std::fs::read(&path) {
            Ok(bytes) => {
                let v: Value = serde_json::from_slice(&bytes)?;
                state.last_alive = v["last_alive"].as_i64().unwrap_or(0);
                state.seen = serde_json::from_value(v["seen"].clone())?;
                state.input_active =
                    serde_json::from_value(v.get("input_active").cloned().unwrap_or(json!({})))?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(state)
    }
    fn save(&mut self) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        self.seen.retain(|_, time| *time > now - 14 * 86400);
        if let Some(path) = &self.path {
            std::fs::create_dir_all(path.parent().unwrap())?;
            let tmp = path.with_extension("tmp");
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&tmp)?;
            use std::io::Write;
            file.write_all(
                json!({"last_alive":self.last_alive,"seen":self.seen,"input_active":self.input_active})
                    .to_string()
                    .as_bytes(),
            )?;
            file.sync_all()?;
            std::fs::rename(tmp, path)?;
        }
        Ok(())
    }
    pub fn alive(&mut self) {
        let now = chrono::Utc::now().timestamp();
        if now - self.last_alive >= 5 {
            self.last_alive = now;
            if self.save().is_err() {
                tracing::warn!("Cannot persist listener watermark");
            }
        }
    }
    pub fn accept(&mut self, event: &Event) -> bool {
        if matches!(
            event.kind.as_str(),
            "thread.updated" | "thread.removed" | "thread.archived"
        ) && event.payload["thread"]["pendingRuntimeRequest"].is_null()
            && let Some(thread) = &event.thread_id
            && self.input_active.remove(thread).is_some()
            && self.save().is_err()
        {
            tracing::warn!("Cannot persist input episode state");
        }
        if event.kind == "pr.checks_passed" {
            let key =
                json!(["checks", event.payload["pr_url"], event.payload["head_sha"]]).to_string();
            if self.seen.contains_key(&key) {
                return false;
            }
            self.seen.insert(key, chrono::Utc::now().timestamp());
            if self.save().is_err() {
                tracing::warn!("Cannot persist PR head dedupe state");
            }
            return true;
        }
        if event.kind == "request.opened" {
            let Some(thread) = &event.thread_id else {
                return false;
            };
            let identity =
                json!([event.payload["run_id"], event.payload["request_id"]]).to_string();
            if self.input_active.get(thread) == Some(&identity) {
                return false;
            }
            self.input_active.insert(thread.clone(), identity);
            if self.save().is_err() {
                tracing::warn!("Cannot persist input episode state");
            }
            return true;
        }
        if event.kind != "run.status.changed" || event.payload["source"] == "projection" {
            return true;
        }
        let status = event.payload["new_status"].as_str().unwrap_or("");
        if !matches!(status, "completed" | "settled" | "failed") {
            return true;
        }
        let key = json!([
            event.thread_id,
            event.payload["run_id"],
            if event.payload["run_id"].is_null() {
                Some(status)
            } else {
                None
            },
            if event.payload["run_id"].is_null() {
                event.timestamp.clone()
            } else {
                None
            }
        ])
        .to_string();
        // Honor keys written by the earlier thread/run/status schema as well.
        let legacy_seen = !event.payload["run_id"].is_null()
            && self.seen.keys().any(|key| {
                serde_json::from_str::<Value>(key).ok().is_some_and(|v| {
                    v[0] == serde_json::to_value(&event.thread_id).unwrap_or(Value::Null)
                        && v[1] == event.payload["run_id"]
                })
            });
        if legacy_seen || self.seen.contains_key(&key) {
            return false;
        }
        self.seen.insert(key, chrono::Utc::now().timestamp());
        if self.save().is_err() {
            tracing::warn!("Cannot persist run dedupe state");
        }
        true
    }
}
pub struct DurableSink<S> {
    pub sink: S,
    pub history: Mutex<History>,
}
impl<S: EventSink> EventSink for DurableSink<S> {
    fn handle(&self, event: &Event) {
        TerminalSink.handle(event);
        if self.history.lock().unwrap().accept(event) {
            self.sink.handle(event);
            if event.kind == "run.status.changed" {
                let status = event.payload["new_status"].as_str().unwrap_or("");
                let name = match status {
                    "running" | "starting" => Some("run.started"),
                    "completed" | "settled" => Some("run.finished"),
                    "failed" => Some("run.failed"),
                    "cancelled" | "canceled" => Some("run.cancelled"),
                    _ => None,
                };
                if let Some(name) = name {
                    tracing::info!(event = name, thread = ?event.thread_id, run = ?event.payload["run_id"], "Run lifecycle");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::Normalizer;
    #[test]
    fn projection_does_not_consume_live_outcome_and_final_statuses_share_key() {
        let mut n = Normalizer::default();
        let events = n.apply(&json!({"kind":"thread.updated","thread":{"id":"t","latestRunId":"r","status":"completed"}}));
        let mut event = events
            .into_iter()
            .find(|e| e.kind == "run.status.changed")
            .unwrap();
        let mut h = History::default();
        event.payload["source"] = json!("projection");
        assert!(h.accept(&event));
        event.payload["source"] = Value::Null;
        assert!(h.accept(&event));
        event.payload["new_status"] = json!("settled");
        assert!(!h.accept(&event));
        event.payload["new_status"] = json!("failed");
        assert!(!h.accept(&event));
    }
    #[test]
    fn persists_end_keys_across_restart() {
        let path =
            std::env::temp_dir().join(format!("t3-notify-state-{}.json", rand::random::<u64>()));
        let mut n = Normalizer::default();
        let events = n.apply(&json!({"kind":"thread.updated","thread":{"id":"test-thread","latestRunId":"test-run","status":"failed"}}));
        let event = events
            .iter()
            .find(|e| e.kind == "run.status.changed")
            .unwrap();
        let mut history = History::load(path.clone()).unwrap();
        assert!(history.accept(event));
        assert!(!history.accept(event));
        assert!(!History::load(path.clone()).unwrap().accept(event));
        std::fs::remove_file(path).unwrap();
    }
}
