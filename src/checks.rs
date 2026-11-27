//! T3 linked-PR snapshot is a hint; detail supplies checks and the exact head SHA.
use crate::events::{Event, Normalizer};
use serde_json::{Value, json};
use std::collections::HashMap;
#[derive(Default)]
pub struct Checks {
    pending: HashMap<String, (String, Value)>,
    next: u64,
}
impl Checks {
    pub fn requests(&mut self, thread: &Value) -> Vec<Value> {
        let mut requests = Vec::new();
        let Some(id) = thread["id"].as_str() else {
            return requests;
        };
        // Invalidate older detail reads when this thread changes, including unlink/archive.
        self.pending.retain(|_, (tid, _)| tid != id);
        if let Some(links) = thread["pullRequests"].as_array() {
            for link in links {
                if link["snapshot"]["checksState"] != "passing"
                    || link["snapshot"]["state"] != "open"
                {
                    continue;
                }
                self.next += 1;
                let request_id = format!("checks-{}", self.next);
                self.pending
                    .insert(request_id.clone(), (id.into(), link.clone()));
                requests.push(json!({"_tag":"Request","id":request_id,"tag":"pullRequests.detail","payload":{"projectId":thread["projectId"],"host":link["host"],"repository":link["repository"],"number":link["number"],"allowStale":false},"headers":[]}));
            }
        }
        requests
    }
    pub fn reply(&mut self, frame: &Value, normalizer: &Normalizer) -> Option<Event> {
        let id = frame["requestId"].as_str()?;
        let (thread, link) = self.pending.remove(id)?;
        if frame["exit"]["_tag"] != "Success" {
            return None;
        }
        let detail = &frame["exit"]["value"];
        if detail["headSha"].as_str().is_none_or(str::is_empty) {
            tracing::warn!("T3 PR detail has no headSha; checks_passed requires a newer T3 server");
            return None;
        }
        let checks = detail["checks"].as_array()?;
        if detail["state"] != "open"
            || checks.is_empty()
            || checks.iter().any(|c| c["status"] != "success")
        {
            return None;
        }
        if detail["url"] != link["url"]
            || detail["number"] != link["number"]
            || detail["repository"] != link["repository"]
        {
            return None;
        }
        normalizer.checks_passed(&thread, detail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::History;
    #[test]
    fn exact_detail_fields_and_persistent_head_dedupe() {
        let mut normalizer = Normalizer::default();
        let thread = json!({"id":"t","title":"Title","projectId":"p","latestRunId":"r","latestRunOrdinal":3,"pullRequests":[{"host":"github.com","repository":"test/repo","number":1,"url":"https://example.invalid/pr/1","snapshot":{"state":"open","checksState":"passing"}}]});
        normalizer.apply(&json!({"kind":"thread.updated","thread":thread}));
        let path = std::env::temp_dir().join(format!("t3-checks-{}.json", rand::random::<u64>()));
        let mut history = History::load(path.clone()).unwrap();
        for (sha, accepted) in [("head-a", true), ("head-a", false), ("head-b", true)] {
            let mut tracker = Checks::default();
            let requests = tracker.requests(&thread);
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["tag"], "pullRequests.detail");
            let event=tracker.reply(&json!({"requestId":requests[0]["id"],"exit":{"_tag":"Success","value":{"state":"open","repository":"test/repo","number":1,"url":"https://example.invalid/pr/1","headSha":sha,"checks":[{"status":"success"}]}}}),&normalizer).unwrap();
            assert_eq!(history.accept(&event), accepted);
            history = History::load(path.clone()).unwrap();
        }
        let mut tracker = Checks::default();
        for statuses in [
            vec![],
            vec!["success", "pending"],
            vec!["failure"],
            vec!["skipped"],
        ] {
            let request = tracker.requests(&thread).remove(0);
            assert!(tracker.reply(&json!({"requestId":request["id"],"exit":{"_tag":"Success","value":{"state":"open","repository":"test/repo","number":1,"url":"https://example.invalid/pr/1","headSha":"head-c","checks":statuses.iter().map(|s|json!({"status":s})).collect::<Vec<_>>()}}}),&normalizer).is_none());
        }
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn rejects_missing_head_and_stale_detail_reply() {
        let mut tracker = Checks::default();
        let n = Normalizer::default();
        let thread = json!({"id":"t","projectId":"p","pullRequests":[{"host":"github.com","repository":"test/repo","number":1,"url":"https://example.invalid/pr/1","snapshot":{"state":"open","checksState":"passing"}}]});
        let request = tracker.requests(&thread).remove(0);
        assert!(tracker.reply(&json!({"requestId":request["id"],"exit":{"_tag":"Success","value":{"checks":[{"status":"success"}]}}}),&n).is_none());
        let request = tracker.requests(&thread).remove(0);
        tracker.requests(&json!({"id":"t","pullRequests":[]}));
        assert!(
            tracker
                .reply(
                    &json!({"requestId":request["id"],"exit":{"_tag":"Success","value":{}}}),
                    &n
                )
                .is_none()
        );
        let mut pending = thread.clone();
        pending["pullRequests"][0]["snapshot"]["checksState"] = json!("pending");
        assert!(tracker.requests(&pending).is_empty());
    }
}
