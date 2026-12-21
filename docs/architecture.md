# Architecture

## Components

```text
notimux/protocol.py     Pure wire shapes, SSE frame decoding, event envelopes
notimux/client.py       Async MCP Events HTTP client (discover/list/poll/stream)
notimux/state.py        Profile-scoped SQLite subscriptions, cursors, receipts
notimux/targets.py      Explicit target normalization and delivery abstraction
notimux/subscriptions.py Worker supervision, transport fallback, cursor rules
notimux/adapter.py       Hermes platform adapter lifecycle
notimux/tools.py         Agent-facing subscription management tools
```

The layers are deliberately separated:

- `protocol.py` and `client.py` know MCP Events, not Hermes.
- `targets.py` knows Hermes delivery rails, not MCP Events.
- `state.py` knows durable local facts, not HTTP or Hermes.
- `subscriptions.py` is the only module that composes all three.

## Delivery flow

```text
SubscriptionWorker
  │
  ├─ stream mode: events/stream
  │    active → event(s) → heartbeat(s) → terminated/final
  │
  ├─ poll mode: events/poll with maxEvents=1
  │    one occurrence per request, so every response cursor
  │    is also a per-event admission watermark
  │
  ▼
DeliveryTarget
  │
  ├─ session          ctx.inject_message(..., session_key=...)
  └─ dedicated        BasePlatformAdapter.handle_message(MessageEvent)
                     internal=True, allow_gateway_control=False
  │
  ▼
StateStore.record_delivery(subscription_id, event_id, cursor)
```

## Why poll uses one event per request

notimux poll occurrences do not carry individual cursors; the response cursor
covers the whole returned batch. Requesting `maxEvents: 1` makes each response
cursor a per-event watermark. The plugin can therefore honor its core rule
exactly:

> Persist a cursor only after Hermes has accepted that event.

With a larger batch, a mid-batch delivery failure could only be represented by
discarding the batch cursor, which would replay already accepted events, or by
advancing it, which would lose the failed event. One event per poll avoids both.

Stream mode does not have this problem because every event frame carries its own
cursor.

## Cursor semantics

- A null cursor starts from now.
- An `active` stream cursor names the position before delivery begins and is
  safe to persist before the first event.
- An event cursor is persisted only after target admission.
- Heartbeat cursors are liveness signals, not admission watermarks.
- Empty poll cursors are safe to persist because no occurrence needs admission.
- A truncated result or active frame first delivers an explicit control notice.
  The control receipt alone never advances the cursor; the cursor advances only
  when the accompanying occurrence is admitted, or when the result/active frame
  contains no occurrence.

## Failure behavior

- A target rejection leaves the cursor unchanged.
- Terminal notimux errors (`NotFound`, `Forbidden`) mark the subscription error
  and stop its worker instead of hot-looping.
- Push-cap and unsupported errors fall back to poll when transport is `auto`.
- Network failures use bounded exponential backoff with jitter.
- A missing or deleted session target is a routing error. The plugin never
  redirects events to another session.
