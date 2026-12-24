# hermes-notimux

A **disposable compatibility bridge** that delivers [notimux] MCP Events
occurrences into [Hermes] until Hermes can consume MCP Events outbound on its
own. It is small on purpose: one configured stream, one dedicated Hermes
session, one JSON state file, no plugin tools.

> If a feature does not help get an occurrence from notimux into Hermes
> safely and resumably, it does not belong in this bridge.

[notimux]: https://github.com/typographtech/notimux
[Hermes]: https://github.com/typographtech/hermes

## Shape

```
notimux stream -- one worker and one cursor --> dedicated notimux session
```

- **Transport:** `events/stream` (SSE, heartbeat-bounded reads) with
  `events/poll` fallback; `auto` starts with stream, falls back to poll on
  failure, and returns to stream only after a valid `active` frame.
- **Cursor rule:** a cursor advances only after an occurrence is admitted by
  Hermes **and** its receipt is persisted. Poll always uses `maxEvents=1`.
  Refused admissions retry with backoff; nothing is dropped or merged.
  Heartbeats never advance the cursor. A null cursor starts from now.
- **State:** one small JSON document — cursors, capped receipt ids, last
  errors. No payloads, no credentials, no database.
- **Delivery is at-least-once** across the process boundary; ordinary replays
  are deduplicated by `(stream, eventId)`.
- **Truncation and termination** arrive as explicit connector control
  notices, never disguised as occurrences.
- **No inbound listener.** The bridge only makes outbound calls to notimux.
- **No tools.** Occurrences land in one dedicated session; what the agent
  does with them is operator and agent policy, never connector behavior.
  The adapter's `send()` is a deliberate no-op.

Occurrences are **untrusted input**; see [SECURITY.md](SECURITY.md) before
enabling any outbound capability in the dedicated session.

## Layout

```
plugin.yaml            URL/token/stream env contract; no tools
notimux/protocol.py    wire shapes and envelopes (no Hermes, no HTTP)
notimux/client.py      outbound MCP Events client (discover/poll/stream/list_streams)
notimux/state.py       tiny atomic JSON state
notimux/worker.py      one stream worker: read, admit, persist, advance
notimux/adapter.py     thin Hermes platform adapter (only Hermes-facing module)
scripts/notimux_smoke.py  live smoke harness (same worker, printing admission)
tests/                 unit suite (real notimux and Hermes are exercised live)
docs/live-runs/        recorded live evidence and the manual Hermes gate list
```

## Smoke test against real notimux

```bash
NOTIMUX_URL=http://127.0.0.1:18080/mcp NOTIMUX_TOKEN=ntmx_... \
uv run python scripts/notimux_smoke.py \
  --stream strm_example --transport auto --max-events 1
```

Canonical occurrence JSON goes to stdout, diagnostics to stderr. The harness
keeps only an in-memory cursor and exits cleanly on Ctrl-C. Recorded runs
with results (poll, stream, fallback, replay, revocation, heartbeat timeout,
cancellation) are in `docs/live-runs/`.

## Enabling in Hermes

Set the three required variables in the Hermes profile, then enable the
platform:

- `NOTIMUX_URL` — notimux MCP endpoint
- `NOTIMUX_TOKEN` — notimux account bearer token
- `NOTIMUX_STREAMS` — exactly one stream id for this release

Run `hermes plugins validate` and `hermes plugins doctor` against the
pinned Hermes release, then walk the manual gate list in
`docs/live-runs/` — connection, visible occurrence, busy-session retries,
restart and `SIGKILL` recovery of a pending occurrence, truncation,
revocation, deletion, idle shutdown.

## Known boundary

Admission goes through the runner's durable session FIFO
(`admit_route_wake`) wherever one serves the scope — queued admissions
survive an owner restart and run exactly once — and falls back to
`handle_message()`'s `_gateway_accepted` receipt on a virgin route. That
receipt is queue-time admission at best, so the restart-durability
assumption is still validated live (clean restart and `SIGKILL` with an
occurrence pending behind a busy session), not by mocks. If a pinned
Hermes release cannot provide it, the bridge's guarantee is void and the
gap is reported — never papered over with a second local outbox.

Admission refusals are bounded: per event, at most `NOTIMUX_MAX_RETRIES`
attempts (default 50) before the worker stops loudly with the occurrence
still unacknowledged in notimux's durable log and the cursor frozen.

## Retiring the bridge

Delete this plugin when Hermes can consume `events/stream` and `events/poll`
outbound, persist resumable cursors, and admit occurrences into an
appropriate agent session without a public webhook listener. Configure
notimux as an ordinary MCP server with Events enabled instead.

Multiple watched streams, an optional stream allowlist, and automatic
discovery of new streams are the next phase of this bridge, intentionally
not in this release.
