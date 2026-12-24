# AGENTS.md

Development instructions for coding agents working on `hermes-notimux`.

This repository is a disposable compatibility bridge, not a long-term plugin
product. If a change does not help get an occurrence from notimux into Hermes
safely and resumably, it does not belong here.

## Architectural invariants

1. **The bridge is content-blind.** Do not inspect occurrence payloads,
   headers, or any other occurrence content to decide trust, relevance,
   routing, tool access, or safety.
2. **There is exactly one delivery destination.** Every occurrence goes into
   one fixed, dedicated notimux session. There are no target kinds, no
   session-selection logic, and no fallback destinations. A missing or busy
   session is a delivery failure, never a reason to redirect.
3. **One stream is one worker and one cursor.** Multiple streams fan out as
   multiple workers with independent cursors, never by coupling several
   streams to one acknowledgement path.
4. **Cursor advancement follows accepted admission and a persisted receipt.**
   `handle_message()` returning, `_gateway_accepted`, or placement in a
   process-local pending slot is not by itself proof of restart-durable
   admission. The live restart gate decides that; do not weaken the commit
   boundary to make delivery appear smoother than it is.
5. **Delivery is at-least-once.** Deduplicate ordinary replays by
   `(stream_id, event_id)` and document crash windows rather than pretending
   exactly-once across the notimux/Hermes boundary.
6. **Transport control notices are not upstream events.** Truncation and
   termination notices carry an explicit connector control type and never
   masquerade as occurrences.
7. **No inbound network listener.** The bridge only makes outbound HTTPS
   calls to notimux. Never add a webhook listener to this repository.
8. **No connector-authored task policy.** Do not turn payloads into prompts
   such as "review this PR." The dedicated session's agent and its operator
   determine what happens with an occurrence.
9. **Use documented Hermes plugin APIs only.** Do not import, wrap, or patch
   private Hermes internals. The adapter (`notimux/adapter.py`) is the only
   Hermes-facing module; everything else must stay importable without Hermes.
10. **Credentials stay profile-scoped.** Read `NOTIMUX_URL` and
    `NOTIMUX_TOKEN` through Hermes's secret-scope path. Never write tokens
    to state, logs, event text, or tool results.
11. **Heartbeats are liveness, not progress.** Never advance a persisted
    cursor on a heartbeat. Truncation never advances past an unadmitted
    occurrence.

## Implementation rules

- Keep `protocol.py`, `client.py`, `state.py`, and `worker.py` free of Hermes
  imports; the worker receives admission as a plain callback.
- Keep JSON state tiny: cursors, capped receipt ids, and short error strings.
  Never store payloads or credentials. Never build a storage abstraction for
  hypothetical future backends.
- Poll always requests `maxEvents=1`, so a response cursor is always a
  single-occurrence admission watermark. Do not implement batch delivery.
- Test protocol behavior against real notimux semantics from the local
  `typograph/notimux` checkout or its published agent guide, and record live
  runs under `docs/live-runs/`.
- Preserve exact occurrence fields when rendering event text. Do not
  truncate, rewrite, sanitize, or editorialize payloads.
- Surface transport failures in worker status and adapter status. Never
  silently drop events.
- Never hold the admission lock across agent execution; it covers only the
  admission call and the small state commits.
- Prefer the runner's durable session FIFO (`admit_route_wake`) over the
  adapter receipt when one serves the scope; treat `handle_message()`'s
  `_gateway_accepted` receipt as the fallback and never as proof of
  durability. An admission during a gateway drain is a refusal, not
  delivery. Raised admission refusals are retried, never terminal crashes.
- Admission retries are bounded per event (`max_retries`, default 50,
  operator-tunable via `NOTIMUX_MAX_RETRIES`). When the budget trips, the
  worker stops loudly and the occurrence stays unacknowledged in notimux's
  durable log — never advance the cursor past it, never call that delivery.
- No plugin tools, no subscription management, no stream creation, no
  filtering, no digests, no multi-profile claims, no second outbox. If a
  restart-durable admission gap appears, stop and report it; do not hide it
  behind local queuing.

## Common commands

```bash
uv run --extra dev python -m pytest -q
python -m compileall .
```

Live smoke against a real notimux (see `docs/live-runs/` for recorded runs):

```bash
NOTIMUX_URL=http://127.0.0.1:18080/mcp NOTIMUX_TOKEN=ntmx_... \
uv run python scripts/notimux_smoke.py --stream strm_example \
  --transport auto --max-events 1
```

Hermes-side validation, in a Hermes environment (also the manual gate list
in `docs/live-runs/`):

```bash
hermes plugins validate /path/to/hermes-notimux --install-deps
hermes plugins doctor /path/to/hermes-notimux
```
