# t3-notify

Read-only Rust service that logs T3 Code's live orchestration shell events.
Optional webhook forwarding is available. Requires Rust/Cargo and a running T3 Code server.

## Build and run

```sh
cargo build
cargo clippy --all-targets -- -D warnings
cargo test
# Use an existing T3 Code bearer token (for example the token issued for T3 Tots):
cargo run -- --token-file /path/to/t3-tots/token
# Or use environment configuration:
export T3_NOTIFY_TOKEN='your-token'
cargo run -- --server-url http://127.0.0.1:3773
```

Obtain a bearer token through your T3 Code setup/token issuance flow; this service
never extracts browser credentials or issues tokens. Prefer an environment variable
or protected token file over `--token`, which can appear in process listings.

Flags and matching environment variables:

| Flag | Environment | Meaning |
| --- | --- | --- |
| `--server-url` | `T3_NOTIFY_SERVER_URL` | HTTP(S) or WS(S) server origin; overrides discovery |
| `--token` | `T3_NOTIFY_TOKEN` | Bearer token; takes precedence over token file |
| `--token-file` | `T3_NOTIFY_TOKEN_FILE` | File containing the token; reread on reconnect |
| `--home` | `T3_NOTIFY_HOME` | T3 data root or userdata directory |

Discovery follows T3 Tots: `T3_HOME`, then `T3CODE_HOME`, otherwise
`~/.t3/userdata` or `~/.t3/dev`, reading `server-runtime.json` host/port.
If no runtime file exists, try the standard local server at `http://127.0.0.1:3773`
with a warning. Use `--server-url` for a custom port when discovery metadata is
missing. Invalid/unreadable runtime files remain errors.
An explicit home overrides those environment variables. Wildcard bind addresses
resolve to loopback; IPv6 hosts are bracketed. Runtime discovery repeats on every
reconnect, so a restarted server can change ports. Ctrl-C stops the service.
`RUST_LOG=debug` controls tracing verbosity.

## Verify

Start T3 Code, then the logger. Look for `Connected` and a `snapshot` event with
the current thread count. Create/rename a thread, start a run, finish/cancel it,
and trigger a question or approval in T3 Code. Observe `thread.updated`,
`run.status.changed`, `run.changed`, and `request.changed` entries with thread ID,
title, project, timestamp (when supplied), and a bounded summary. Stop/restart T3
Code to check automatic reconnect and a fresh snapshot. Failed connections retry
with exponential backoff from 1 to 60 seconds with jitter. Check token validity and URL if
connections repeatedly fail. Disconnect warnings include the underlying cause; handshake rejections include the
HTTP status but omit response headers and bodies. The bearer token is redacted.

The tracing prefix is local receipt time; the timestamp field is the server event
or thread update time when available. Terminal control characters are escaped.
Summaries may contain private thread/request content: treat terminal logs accordingly.

## Protocol and scope

Based on [T3 Tots t3listen](https://github.com/Deepusleepy/t3-tots/blob/main/tools/t3listen)
and [t3ctl](https://github.com/Deepusleepy/t3-tots/blob/main/tools/t3ctl), studied
2026-11-15. This is an internal, unstable T3 API:

- Connect `/ws?orchestrationProtocol=2` with `Authorization: Bearer …` and
  `x-t3-orchestration-protocol: 2`.
- Send a `Request` for `orchestration.subscribeShell`; handle single/batched
  frames, acknowledge each `Chunk`, and exchange protocol Ping/Pong.
- Consume `snapshot`, `project.updated`, `thread.updated`, `thread.removed`,
  and log future/unknown item kinds too. Subagent thread IDs remain opaque strings;
  their title, project, parent metadata and lifecycle events are retained. Invalid
  JSON and malformed thread updates are warned about and skipped. Reconnect on Exit/Defect, socket close,
  or 75 seconds without traffic; send heartbeat every 25 seconds.

As in the reference, run ends and approvals/questions are represented by thread
status, active-run, and pending-runtime-request changes rather than independent
shell event types. A newly observed thread is logged as `thread.created`; initial
snapshot threads are not reported as newly created. Full message text, detailed
errors, and all request details are not supplied by this shell subscription. T3
Tots additionally fetches `/api/orchestration/threads/{id}` for detailed projections;
this service also reads run projections for catch-up. It does not claim a full
message stream. New raw event kinds are forwarded to the sink automatically.

Reconnects refresh current state and inspect run projections for catch-up (see below).
Messages are not replayed; webhook delivery is not durable.

`events::Normalizer` converts shell values to `Event` (routing metadata plus original
JSON). `EventSink` isolates handling; `TerminalSink` is the initial implementation.
The webhook sink adds asynchronous delivery without changing the wire protocol.
Per-thread/project destination mapping remains a future extension.

## Webhook sink

Set `T3_NOTIFY_WEBHOOK_URL` and `T3_NOTIFY_WEBHOOK_AUTH` in your runtime environment.
Auth is the **full Authorization header value**, including its scheme. Never put
credentials in source control or paste them into logs. With no webhook URL the
service continues as a terminal logger.

Alternatively create `~/.t3-notify/webhook.json` outside this repository, with JSON
string fields `url` and `auth`, (no status list is required).
On Unix, run `chmod 600 ~/.t3-notify/webhook.json`; other permissions are rejected.
Environment values override file fields. Legacy `T3_NOTIFY_WEBHOOK_STATUSES` and config `statuses` are ignored: webhook
routing is fixed to live completed/settled and failed run outcomes.

Run `cargo run -- --token-file /path/to/t3-tots/token --dry-run` to print the JSON
payload without sending HTTP requests. Dry-run also works without webhook credentials.
Trigger a status transition to a configured status and inspect the printed payload.
Payload fields are `event`, `thread_id`, `title`, `project_id`, `project`, `timestamp`,
`old_status`, `new_status`, `run_id`, and `summary`. Missing metadata is JSON null.
Only live `run.status.changed` events reaching completed/settled or failed are
forwarded as `run.finished` or `run.failed`. Projection/startup/catch-up events
remain local logs and never enter the delivery queue.
This uses the shell's exact status strings; a shell transition to `idle` does not
count as `completed`. Running/preparing/starting/waiting and cancelled statuses are never forwarded.

Delivery runs on a bounded queue (256 items), with a 15 second request timeout,
5 attempts and backoff of 1, 2, 4, 8 seconds. Redirects are disabled to protect the
auth header. Failures log the destination host/path (never query strings), HTTP status, a
redacted response excerpt of at most 200 characters, and error kind. Authorization
values are never logged. A pasted `Authorization:` prefix is stripped case-insensitively
and surrounding whitespace/newlines are trimmed. Requests use application/json.
HTTP 4xx responses other than 429 are not retried. A full
queue drops events with a warning. Success is deduplicated by thread and run ID
in memory at delivery, with persistent run-end emission deduplication below. Run IDs are recovered from latestRunId / activeRunId in the current or preceding
thread snapshot. Without a run ID, deduplication uses thread ID, new status and
event timestamp; run_id is null in the payload. Only missing thread IDs are skipped.
If both run ID and timestamp are absent, repeated identical thread/status events
share a fallback key for the process lifetime.
Run-end emission deduplication persists across restarts (see below). Retry after an ambiguous network
failure can repeat a POST already accepted by the receiver; receivers should also
use thread_id + run_id for idempotency. Exhausted failures are logged and dropped.
Ctrl-C exits immediately and does not drain queued deliveries.

## Live subscription and catch-up

Each connection sends exactly one shell subscription. Only its first snapshot
seeds threads; later snapshots refresh project names without discarding thread state.
Thread updates are processed as they arrive and lifecycle logs include `run.started`,
`run.finished`, `run.failed`, and `run.cancelled`. Removed/archived threads leave the cache.
Chunks are acknowledged before handling their values. Ping/Pong and a 25-second
heartbeat detect silent connections (75 seconds); reconnect backoff has jitter
and grows to a 60-second cap. Connection-owned background tasks are cancelled on
close and their results carry a connection generation.

Background projection reads (at most eight concurrent requests) inspect run history
on the initial snapshot and thread updates, without blocking live shell events.
On reconnect they replay ends since the previous last-alive watermark minus two
minutes. First startup uses a two-minute window. Failed runs count even without a
start timestamp, including older failures not previously recorded. Projection errors
are retried by subsequent updates/reconnects. Catch-up requires permission to read
`/api/orchestration/threads/{id}`; it does not replay messages.

`~/.t3-notify/events-state.json` stores the last-alive watermark and dedupe identities
(thread + run + final status; timestamp fallback without a run ID). Writes are atomic,
with Unix mode 0600 for newly created files; keys expire after 14 days. No payload,
title, auth, or token is stored. Run-end emission is deduplicated across reconnects
and process restarts, including dry-run emissions. This tracks emitted events, not
confirmed webhook deliveries: an interrupted or exhausted webhook send is not a
durable outbox. Run a single service instance per state file.

Webhook bodies additionally carry `final_status`, `run_ordinal`, `pr_url`, and
`needs_input` (the pending request when known). Unavailable metadata is null.
Live final outcomes are deduplicated persistently by thread/run across final status
changes; existing state files remain compatible. Local logging runs before webhook
filtering and deduplication, so suppressed/replayed events are still visible locally.


## Needs-input episodes

Live `thread.updated` items with a newly present/changed `pendingRuntimeRequest.id`
also POST `event: "request.opened"`, `status: "needs_input"`. This follows the T3
Tots runtime-request signal rather than interpreting `waiting` as user input.
`user_input` covers questions/prompts; approval requests use the same pending
request field. Plan confirmation triggers only when T3 exposes a pending request.
Internal `dynamic_tool_call` / `auth_refresh` requests, resolved requests, and
`responseCapability.type: "not_resumable"` are excluded, as in the reference.
Snapshots/projections do not open input episodes or send webhooks.

Active request identities persist across restart. Repeated events for the same
thread/run/request do not send again; clearing the pending request on resume closes
the episode, so a subsequent input request sends once again, even within the same
run. Each input payload has `request_id` and `episode_id`. Input dedupe is separate
from terminal run-outcome dedupe; completion/failure can still send afterwards.
All webhooks now include a router-friendly `status` field.

## Linked PR checks passed

On live `thread.updated`, an open `thread.pullRequests[]` link with
`snapshot.checksState == "passing"` prompts a `pullRequests.detail` RPC on the
existing T3 WebSocket (`projectId`, `host`, `repository`, `number`, `allowStale: false`).
No GitHub token or new credential path is introduced. Only a detail response with
non-empty `headSha` and non-empty `checks` where **every** `checks[].status` is
`success` produces `event: "pr.checks_passed"`, `status: "checks_passed"`.
Pending, failed, skipped, neutral, cancelled, empty and unknown check results do
not qualify. Initial shell snapshots/projection replay do not trigger these POSTs.

The payload carries `head_sha`, `pr_url`, and the latest thread run metadata.
PR URL + head SHA is deduplicated persistently, independently of runs and input
episodes. A new head SHA can send again; repeated updates cannot. Unlinked or
removed threads and superseded detail responses cannot generate a notification.
Existing 14-day dedupe retention applies. T3's linked-PR refresh cadence determines
notification latency; this service does not poll GitHub independently.

Compatibility: `ThreadPullRequestSnapshot` includes `checksState` but does not
include the head SHA. The current upstream
[PullRequestDetail contract](https://github.com/pingdotgg/t3code/blob/main/packages/contracts/src/pullRequest.ts)
includes optional `headSha`. The installed Alpha bundle inspected during development
has an older detail contract without that field: it will log a compatibility warning
and skip delivery. Upgrade T3 to a build that returns `headSha` to enable this feature.
Without that field, safe per-head notification would require a host API lookup;
no such fallback or additional credentials have been implemented.
