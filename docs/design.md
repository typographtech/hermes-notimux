# Design decisions

This document records the load-bearing decisions behind `hermes-notimux`.

## 1. The connector is content-blind

notimux authenticates upstream deliveries and preserves opaque bytes. This
plugin preserves the same boundary on the Hermes side.

The plugin may attach connector provenance:

```json
{
  "kind": "notimux.event",
  "subscription": {
    "id": "repo-work",
    "event_name": "github.webhook",
    "stream_id": "strm_repo"
  },
  "occurrence": { "...": "exact notimux wire occurrence" }
}
```

It does not:

- Inspect or classify commit messages, PR titles, issue bodies, or payment data.
- Filter by content.
- Turn payloads into tasks.
- Grant or narrow tool access based on content.
- Add a second trust system between notimux and Hermes.

A valid upstream signature authenticates a sender. Whether the sender's
business fields are truthful or malicious is the agent's concern.

## 2. Routing is contextual, not connector-inferred

There is no default destination. A subscription explicitly chooses a target.

Supported targets:

| Target | Meaning |
| --- | --- |
| `session` | An existing durable Hermes session key |
| `current_session` | Resolve once to the session invoking `notimux_subscribe` |
| `dedicated_session` | A stable notimux conversation for an independent worker |

This supports both common cases without privileging either:

- An agent managing a GitHub repository can subscribe that repo's stream to its
  ongoing work session.
- The same agent can route a broader stream to a dedicated triage session that
  digests notifications for a human.

`current_session` is a creation-time convenience, not a live alias. The resolved
session key is persisted. Later calls from other sessions never redirect the
subscription.

## 3. One subscription is one source, one target, one cursor

Local subscription state is the unit of fan-out and failure isolation.

```text
github.webhook(strm_repo) → session ses_repo_work    → cursor A
github.webhook(strm_repo) → dedicated session triage → cursor B
```

This avoids a multi-target acknowledgement system:

- One target cannot block another.
- Removing one subscription cannot affect another's cursor.
- Restart recovery is per subscription.
- The same source event can be delivered to several independent conversations.

## 4. Hermes admission is the cursor-commit boundary

Receiving an SSE frame or poll response is transport, not delivery. The plugin
advances a cursor only after the selected Hermes target accepts the occurrence.

For existing sessions, acceptance is `ctx.inject_message(...)` returning true.
For dedicated sessions, it is the documented message admission receipt used by
platform adapters.

## 5. Delivery is at-least-once, not exactly-once

A crash between Hermes admission and the local cursor commit can replay an
event. This is unavoidable across two processes without a shared transaction.
The plugin therefore:

- Deduplicates ordinary replays with `(subscription_id, eventId)` receipts.
- Uses stable Hermes message IDs so Hermes-side admission can also recognize
  repeats where supported.
- Documents the crash window instead of hiding it.

## 6. notimux remains the durable outbox

The plugin does not copy full payloads into a second queue. It stores only:

- Subscription definitions.
- Opaque cursors.
- Event receipts.
- Status and error facts.

If Hermes is asleep or offline, notimux retains events according to its stream
retention policy. On reconnect, each worker resumes from its last accepted
cursor.

## 7. Transport control notices are explicit

Retention gaps and subscription termination are connector facts, not upstream
events. They are rendered as:

```json
{
  "kind": "notimux.control",
  "subscription": {"id": "triage"},
  "type": "truncated",
  "cursor": "..."
}
```

They never carry a GitHub or Stripe occurrence shape and never masquerade as
provider content.

## 8. No inbound listener

Hermes's experimental MCP Events webhook mode is not used. The plugin only makes
outbound HTTPS requests to the configured notimux MCP endpoint. There is no
public URL, tunnel, port forward, or webhook listener.

## 9. Dedicated sessions have no automatic external reply

The adapter's `send()` is a local no-op for dedicated notimux sessions. Responses
remain in Hermes history. If the agent wants to comment on GitHub, notify
Telegram, or call another service, it uses its normal tools and existing Hermes
authorization and approval behavior.

This keeps the connector out of outbound action policy.

## 10. State and credentials follow Hermes profile scope

Subscription state uses Hermes plugin storage, which follows the active profile
and survives plugin updates. Credentials are read through Hermes's
profile-scoped secret mechanism. Tokens are never written to the database, logs,
tool results, or event text.

## 11. Use only documented Hermes APIs

The plugin uses the public platform-adapter and plugin context surfaces. It does
not patch core methods, import private gateway internals, or rely on undocumented
module paths.

Service-adapter registration fields are feature-detected so older Hermes cores
can still load the plugin.
