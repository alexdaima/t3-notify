use serde_json::Value;
use std::collections::HashMap;

/// Normalized routing metadata plus the original payload for future sinks.
#[derive(Debug)]
pub struct Event {
    pub kind: String,
    pub thread_id: Option<String>,
    pub title: Option<String>,
    pub project_id: Option<String>,
    pub project: Option<String>,
    pub timestamp: Option<String>,
    pub summary: String,
    pub payload: Value,
}
/// Replace or compose this handler to add routing/webhook delivery later.
pub trait EventSink {
    fn handle(&self, event: &Event);
}
pub struct TerminalSink;
impl EventSink for TerminalSink {
    fn handle(&self, e: &Event) {
        // Debug formatting escapes newlines and terminal control characters.
        tracing::info!(event = %e.kind, thread = ?e.thread_id, title = ?e.title,
            project_id = ?e.project_id, project = ?e.project, timestamp = ?e.timestamp,
            summary = ?e.summary, "T3 event");
        let _ = &e.payload; // retained for future sinks; avoid dumping sensitive full payloads
    }
}
#[derive(Default)]
pub struct Normalizer {
    threads: HashMap<String, Value>,
    projects: HashMap<String, String>,
    snapshot_seen: bool,
}
fn string(v: &Value, key: &str) -> Option<String> {
    v[key].as_str().map(str::to_owned)
}
impl Normalizer {
    pub fn checks_passed(&self, id: &str, detail: &Value) -> Option<Event> {
        let thread = self.threads.get(id)?;
        let payload = serde_json::json!({"thread":thread,"run_id":thread["latestRunId"],"head_sha":detail["headSha"],"pr_url":detail["url"],"timestamp":chrono::Utc::now().to_rfc3339()});
        Some(self.event(
            "pr.checks_passed",
            &payload,
            Some(id.into()),
            "All PR head checks passed".into(),
        ))
    }
    pub fn snapshot_seen(&self) -> bool {
        self.snapshot_seen
    }
    pub fn projection(&self, thread: &Value, projection: &Value, since: i64) -> Vec<Event> {
        let mut out = Vec::new();
        if !self
            .threads
            .contains_key(thread["id"].as_str().unwrap_or(""))
        {
            return out;
        }
        if let Some(runs) = projection["runs"].as_array() {
            for run in runs {
                let status = run["status"].as_str().unwrap_or("");
                if !matches!(status, "completed" | "failed" | "cancelled" | "canceled") {
                    continue;
                }
                let at = string(run, "completedAt").or_else(|| string(run, "updatedAt"));
                let seconds = at
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|d| d.timestamp());
                if status != "failed" && (since <= 0 || seconds.is_some_and(|t| t < since)) {
                    continue;
                }
                let id = string(thread, "id");
                let mut v = serde_json::json!({"thread":thread,"run_id":run["id"],"old_status":null,"new_status":status,"source":"projection"});
                if let Some(at) = at {
                    v["timestamp"] = Value::from(at);
                }
                out.push(self.event(
                    "run.status.changed",
                    &v,
                    id,
                    format!("Run {status} (projection)"),
                ));
            }
        }
        out
    }
    pub fn apply(&mut self, v: &Value) -> Vec<Event> {
        let kind = v["kind"].as_str().unwrap_or("unknown");
        if kind == "snapshot" {
            if let Some(projects) = v["snapshot"]["projects"].as_array() {
                for p in projects {
                    if let (Some(id), Some(title)) = (string(p, "id"), string(p, "title")) {
                        self.projects.insert(id, title);
                    }
                }
            }
            if self.snapshot_seen {
                return vec![];
            }
            self.snapshot_seen = true;
            if let Some(threads) = v["snapshot"]["threads"].as_array() {
                for t in threads {
                    if let Some(id) = string(t, "id") {
                        self.threads.insert(id, t.clone());
                    }
                }
            }
            return vec![self.event(
                "snapshot",
                v,
                None,
                format!("Subscribed: {} threads", self.threads.len()),
            )];
        }
        if kind == "project.updated" {
            let p = &v["project"];
            if let (Some(id), Some(title)) = (string(p, "id"), string(p, "title")) {
                self.projects.insert(id, title);
            }
        }
        let id = string(&v["thread"], "id").or_else(|| string(v, "threadId"));
        let mut out = Vec::new();
        if v["location"] == "archive" {
            if let Some(id) = &id {
                self.threads.remove(id);
            }
            return vec![self.event("thread.archived", v, id, "Thread archived".into())];
        }
        if kind == "thread.updated" {
            let t = &v["thread"];
            let prev = id.as_ref().and_then(|id| self.threads.get(id)).cloned();
            if let Some(id) = &id {
                self.threads.insert(id.clone(), t.clone());
            }
            if prev.is_none() {
                out.push(self.event(
                    "thread.created",
                    v,
                    id.clone(),
                    "Thread first observed".into(),
                ));
            }
            let previous_request = prev
                .as_ref()
                .and_then(|p| p["pendingRuntimeRequest"]["id"].as_str());
            let request = &t["pendingRuntimeRequest"];
            if let Some(request_id) = request["id"].as_str()
                && previous_request != Some(request_id)
                && !matches!(
                    request["kind"].as_str(),
                    Some("dynamic_tool_call" | "auth_refresh")
                )
                && request["status"].as_str().is_none_or(|s| s == "pending")
                && request["responseCapability"]["type"] != "not_resumable"
            {
                let mut opened = v.clone();
                opened["run_id"] = t["activeRunId"]
                    .as_str()
                    .or_else(|| t["latestRunId"].as_str())
                    .map(Value::from)
                    .unwrap_or(Value::Null);
                opened["request_id"] = Value::from(request_id);
                opened["episode_id"] = Value::from(format!("{:016x}", rand::random::<u64>()));
                out.push(self.event(
                    "request.opened",
                    &opened,
                    id.clone(),
                    "Thread needs user input".into(),
                ));
            }
            let p = prev.unwrap_or(Value::Null);
            {
                for (field, event) in [
                    ("status", "run.status.changed"),
                    ("activeRunId", "run.changed"),
                    ("pendingRuntimeRequest", "request.changed"),
                ] {
                    if p[field] != t[field]
                        || (field == "status" && p["latestRunId"] != t["latestRunId"])
                    {
                        let mut payload = v.clone();
                        payload["old_status"] = p["status"].clone();
                        payload["new_status"] = t["status"].clone();
                        payload["run_id"] = t["latestRunId"]
                            .as_str()
                            .or_else(|| t["activeRunId"].as_str())
                            .or_else(|| p["latestRunId"].as_str())
                            .or_else(|| p["activeRunId"].as_str())
                            .map(Value::from)
                            .unwrap_or(Value::Null);
                        out.push(self.event(
                            event,
                            &payload,
                            id.clone(),
                            format!("{field}: {} -> {}", short(&p[field]), short(&t[field])),
                        ));
                    }
                }
            }
        }
        let summary = v
            .get("thread")
            .map(|t| {
                format!(
                    "status={} pending={}",
                    short(&t["status"]),
                    short(&t["pendingRuntimeRequest"])
                )
            })
            .unwrap_or_else(|| short(v));
        out.push(self.event(kind, v, id.clone(), summary));
        if kind == "thread.removed"
            && let Some(id) = id
        {
            self.threads.remove(&id);
        }
        out
    }
    fn event(&self, kind: &str, v: &Value, id: Option<String>, summary: String) -> Event {
        let t = id
            .as_ref()
            .and_then(|i| self.threads.get(i))
            .or_else(|| v.get("thread"));
        let project_id = t
            .and_then(|t| string(t, "projectId"))
            .or_else(|| string(v, "projectId"));
        Event {
            kind: kind.into(),
            thread_id: id,
            title: t.and_then(|t| string(t, "title")),
            project: project_id
                .as_ref()
                .and_then(|id| self.projects.get(id))
                .cloned(),
            project_id,
            timestamp: string(v, "timestamp")
                .or_else(|| string(v, "createdAt"))
                .or_else(|| t.and_then(|t| string(t, "updatedAt"))),
            summary,
            payload: v.clone(),
        }
    }
}
fn short(v: &Value) -> String {
    v.to_string().chars().take(240).collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn subagent_ids_and_new_fields_preserve_metadata_and_lifecycle() {
        let mut n = Normalizer::default();
        n.apply(&json!({"kind":"snapshot","snapshot":{"projects":[{"id":"p","title":"mcp-public"}],"threads":[]}}));
        let thread = json!({"id":"thread:subagent:74653b3bd3b0adb5","title":"/root/review_ci_fix","projectId":"p","status":"running","activeRunId":"r","relationshipToParent":"subagent","parentThreadId":"parent","newField":{"unknown":true}});
        let events = n.apply(&json!({"kind":"thread.updated","thread":thread}));
        let created = events.iter().find(|e| e.kind == "thread.created").unwrap();
        assert_eq!(
            created.thread_id.as_deref(),
            Some("thread:subagent:74653b3bd3b0adb5")
        );
        assert_eq!(created.project.as_deref(), Some("mcp-public"));
        assert_eq!(
            created.payload["thread"]["relationshipToParent"],
            "subagent"
        );
        let future = n.apply(&json!({"kind":"future.event","threadId":thread["id"],"extra":[]}));
        assert_eq!(future[0].title.as_deref(), Some("/root/review_ci_fix"));
        let mut finished = thread;
        finished["status"] = json!("completed");
        let events = n.apply(&json!({"kind":"thread.updated","thread":finished}));
        assert!(
            events
                .iter()
                .any(|e| e.kind == "run.status.changed" && e.payload["new_status"] == "completed")
        );
        assert!(!events.iter().any(|e| e.kind == "thread.created"));
    }
    #[test]
    fn snapshot_and_transitions() {
        let mut n = Normalizer::default();
        n.apply(&json!({"kind":"snapshot","snapshot":{"projects":[{"id":"p","title":"Project"}],"threads":[{"id":"t","title":"Hello","projectId":"p","status":"running"}]}}));
        let events = n.apply(&json!({"kind":"thread.updated","thread":{"id":"t","title":"Hello","projectId":"p","status":"idle","pendingRuntimeRequest":{"id":"r","kind":"approval"}}}));
        assert!(events.iter().any(|e| e.kind == "run.status.changed"));
        assert!(events.iter().any(|e| e.kind == "request.changed"));
        assert_eq!(events.last().unwrap().project.as_deref(), Some("Project"));
        assert!(!events.iter().any(|e| e.kind == "thread.created"));
        assert_eq!(
            n.apply(&json!({"kind":"future.event","threadId":"t"}))[0]
                .title
                .as_deref(),
            Some("Hello")
        );
    }
}

#[cfg(test)]
mod live_tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn refresh_preserves_threads_and_failure_without_start() {
        let mut n = Normalizer::default();
        n.apply(&json!({"kind":"snapshot","snapshot":{"threads":[{"id":"t","title":"Title","status":"running","activeRunId":"r"}]}}));
        assert!(
            n.apply(&json!({"kind":"snapshot","snapshot":{"threads":[]}}))
                .is_empty()
        );
        let end = n.apply(&json!({"kind":"thread.updated","thread":{"id":"t","title":"Title","status":"completed","latestRunId":"r"}}));
        assert!(!end.iter().any(|e| e.kind == "thread.created"));
        assert!(end.iter().any(|e| e.kind == "run.status.changed"));
        let projection = json!({"runs":[{"id":"failed-run","status":"failed","startedAt":null}]});
        assert_eq!(
            n.projection(&json!({"id":"t"}), &projection, 0)[0].payload["new_status"],
            "failed"
        );
    }
}
