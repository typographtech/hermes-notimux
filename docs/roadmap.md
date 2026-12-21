# Roadmap

## Phase 0 — Repository and interoperability spike

- Standalone Hermes platform plugin.
- Pure protocol models for notimux MCP Events.
- Async client for `server/discover`, `events/list`, `events/poll`, and
  `events/stream`.
- Unit tests for wire shapes, headers, SSE parsing, and JSON-RPC errors.
- Manual integration against a real notimux instance and a real Hermes checkout.

**Status:** in progress.

## Phase 1 — Poll-first vertical slice

- Profile-scoped SQLite subscription state.
- Explicit target normalization.
- One-event poll requests.
- Cursor advancement only after Hermes admission.
- Receipt deduplication by `(subscription_id, eventId)`.
- Existing-session and dedicated-session delivery.
- Agent subscription tools.

**Status:** initial implementation present; needs live Hermes validation.

## Phase 2 — Push and automatic recovery

- `events/stream` worker path.
- Active/event/heartbeat/terminated/final handling.
- Reconnect from the last accepted cursor.
- Bounded exponential backoff.
- Automatic one-poll fallback while push is unavailable.
- Forced `stream` and `poll` modes.

**Status:** initial implementation present; needs failure-matrix testing.

## Phase 3 — Hermes integration hardening

- Live validation against a pinned Hermes release.
- `hermes plugins validate` and `hermes plugins doctor`.
- Verify session injection permission behavior.
- Verify dedicated-session admission under busy sessions.
- Verify multi-profile credential and state isolation.
- Add adapter-level tests against a real Hermes checkout.

## Phase 4 — End-to-end release

- Recorded GitHub → notimux VPS → laptop Hermes run.
- Restart, sleep/wake, duplicate, truncation, and revocation tests.
- Documentation polish.
- `v0.1.0` tag.
- Optional Hermes plugin-catalog submission.
- Cross-link from the notimux repository's documentation.

## Deliberately deferred

- YAML-declared subscriptions.
- Fresh-session-per-event or per-batch targets.
- Existing cron/job targets.
- Cross-profile or A2A targets.
- Any content-based routing or filtering.
