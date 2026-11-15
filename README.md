# t3-notify

Read-only Rust service that logs T3 Code's live orchestration shell events.
No webhooks are sent. Requires Rust/Cargo and a running T3 Code server.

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
with exponential backoff from 1 to 30 seconds. Check token validity and URL if
connections repeatedly fail. Authentication errors deliberately omit raw headers.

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
  and log future/unknown item kinds too. Reconnect on Exit/Defect, socket close,
  or 75 seconds without traffic; send heartbeat every 25 seconds.

As in the reference, run ends and approvals/questions are represented by thread
status, active-run, and pending-runtime-request changes rather than independent
shell event types. A newly observed thread is logged as `thread.created`; initial
snapshot threads are not reported as newly created. Full message text, detailed
errors, and all request details are not supplied by this shell subscription. T3
Tots additionally fetches `/api/orchestration/threads/{id}` for detailed projections;
this first implementation logs shell summaries only. It does not claim a full
message stream. New raw event kinds are forwarded to the sink automatically.

Reconnects refresh current state, not historical events: changes while disconnected
can be missed and snapshots repeat. No durable replay/delivery guarantee is provided.

`events::Normalizer` converts shell values to `Event` (routing metadata plus original
JSON). `EventSink` isolates handling; `TerminalSink` is the initial implementation.
A future async delivery layer can route by `thread_id`/`project_id` to a webhook sink
without changing discovery or the wire protocol. No mapping or webhook transport
is implemented yet.
