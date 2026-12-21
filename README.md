# hermes-notimux

**A routing-neutral [Hermes Agent](https://hermes-agent.nousresearch.com/) platform
plugin for [notimux](https://github.com/typographtech/notimux) MCP Events.**

Hermes can run on a laptop behind NAT while notimux runs on a VPS. This plugin
opens only **outbound** connections to notimux, consumes `events/stream` with
`events/poll` as a fallback, and delivers complete occurrences to explicit
Hermes destinations chosen per subscription.

The connector is **content-blind** and **routing-neutral**:

- It does not inspect commit messages, PR titles, Stripe payloads, or any other
  notification content.
- It has no default session destination.
- Every local subscription binds one event source, one explicit target, and one
  independent cursor.
- It opens no inbound network listener and requires no public webhook URL.

Status: pre-alpha, Phase 0/1 implementation in progress.

## Why this exists

Hermes's built-in MCP Events support currently implements webhook delivery,
which requires a public HTTPS callback. notimux supports the two NAT-friendly
modes this plugin uses:

```text
events/stream   client-initiated long-lived SSE
events/poll     client-initiated polling with a resumable cursor
```

This plugin implements the subscriber side of those modes as a Hermes platform
plugin, with no changes to Hermes core and no changes to notimux.

## Architecture

```text
GitHub / Stripe / generic senders
              │ public webhooks
              ▼
        notimux on your VPS
        verify · persist · replay
              ▲
              │ outbound HTTPS only
              │ events/stream (events/poll fallback)
              │
┌─────────────┴────────────────────────────────────┐
│ Hermes on your laptop                            │
│                                                  │
│ subscription workers                             │
│   source + explicit target + independent cursor  │
│              │                                   │
│              ▼                                   │
│ existing Hermes session  or  dedicated session    │
│              │                                   │
│              ▼                                   │
│ your agent, model, tools, and memory             │
└──────────────────────────────────────────────────┘
```

Cursor advancement follows **confirmed Hermes admission**, not frame receipt.
Delivery is at-least-once; ordinary replays are deduplicated by
`(subscription_id, eventId)`.

## Installation

From a terminal with Hermes installed:

```bash
hermes plugins install typographtech/hermes-notimux --enable
```

Install the HTTP dependency in Hermes's Python environment if it is not already
present:

```bash
python -m pip install 'httpx>=0.27'
```

Add credentials to the active Hermes profile's environment file:

```bash
NOTIMUX_URL=https://hooks.example.com/mcp
NOTIMUX_TOKEN=ntmx_your_account_token
```

Enable the platform and the plugin's session-injection capability:

```yaml
# ~/.hermes/config.yaml
platforms:
  notimux:
    enabled: true

plugins:
  enabled:
    - notimux
  entries:
    notimux:
      allow_gateway_injection: true
```

`allow_gateway_injection` is required only for subscriptions targeting existing
Hermes sessions. Dedicated notimux sessions work without it.

Then start or restart the gateway:

```bash
hermes gateway run
```

## Creating upstream streams

This plugin manages local consumption. Use notimux's ordinary MCP management
tools to create and configure the upstream stream, for example by configuring
notimux as an MCP server **without** Hermes's experimental `events: true` mode:

```yaml
mcp_servers:
  notimux:
    url: ${NOTIMUX_URL}
    headers:
      Authorization: "Bearer ${NOTIMUX_TOKEN}"
```

The agent can then call notimux's `create_stream`, paste the returned webhook
URL and secret into GitHub, and use this plugin's `notimux_subscribe` tool to
consume the stream locally.

## Subscription targets

There is no implicit destination. Each subscription names one of:

### The session that created it

```json
{
  "subscription_id": "repo-work",
  "stream_id": "strm_repo",
  "event_name": "github.webhook",
  "target_kind": "current_session"
}
```

`current_session` is resolved once, when the subscription is created, and is
stored as a concrete session key. Later calls from other sessions do not redirect
it. This is useful when an agent is managing a repository in an ongoing session
and wants that stream's notifications to join its current work.

### An existing Hermes session

```json
{
  "subscription_id": "repo-followup",
  "stream_id": "strm_repo",
  "event_name": "github.webhook",
  "target_kind": "session",
  "target": "ses_existing_durable_session_key"
}
```

### A dedicated persistent session

```json
{
  "subscription_id": "notification-triage",
  "stream_id": "strm_all",
  "event_name": "webhook.received",
  "target_kind": "dedicated_session",
  "target": "triage"
}
```

Dedicated sessions are stable notimux conversations. They are useful for an
independent triage worker, notification digesting, or monitoring profile.

### Fan-out

Fan-out is explicit and independent. Subscribe the same stream twice:

```text
github.webhook(strm_repo) → session ses_repo_work     → cursor A
github.webhook(strm_repo) → dedicated session triage  → cursor B
```

A stalled or deleted target never blocks the other subscription.

## Transport and replay

- `transport: auto` prefers `events/stream` and uses one-event `events/poll`
  requests while push is unavailable.
- `transport: stream` and `transport: poll` force one mode.
- A null cursor starts from now, matching notimux's semantics.
- After a target accepts an event, its cursor is persisted.
- If a target is busy, unavailable, or rejects delivery, the cursor stays put
  and the event is retried later from notimux.
- Hermes restarts resume from each subscription's last accepted cursor.
- Retention gaps surface as explicit `notimux.control` notices, never as fake
  upstream events.
- notimux remains the durable outbox; the plugin stores only cursors, receipts,
  and status.

## Tools

| Tool | Purpose |
| --- | --- |
| `notimux_subscribe` | Create or update one local subscription and target |
| `notimux_unsubscribe` | Pause with retained cursor, or remove subscription and state |
| `notimux_list_subscriptions` | List subscriptions and status |
| `notimux_status` | Report connection, workers, and subscription health |

## Security boundary

This plugin authenticates to notimux and preserves event bytes. It does not
decide whether a GitHub title, commit message, or Stripe payload is trustworthy,
relevant, or safe. That judgment belongs to the agent and the Hermes tool,
approval, memory, and sandbox configuration that already govern it.

The plugin never:

- Opens an inbound network listener.
- Rewrites payloads into tasks.
- Filters events by content.
- Grants or narrows tool access based on notification content.
- Automatically replies to GitHub, Stripe, Telegram, or any other service.
- Writes credentials to state, logs, or event text.

Dedicated notimux sessions have no automatic reply destination. Agent responses
remain in Hermes history; external action uses the agent's normal tools.

## Development

```bash
uv sync
uv run python -m pytest -q
```

See [`AGENTS.md`](AGENTS.md) for architectural invariants and
[`docs/`](docs/) for the design, configuration, operations, and roadmap.

## License

MIT — see [LICENSE](LICENSE).
