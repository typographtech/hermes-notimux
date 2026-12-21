# Configuration

## Environment variables

Add these to the active Hermes profile's environment file, normally
`~/.hermes/.env`:

| Variable | Required | Meaning |
| --- | --- | --- |
| `NOTIMUX_URL` | yes | notimux MCP endpoint, for example `https://hooks.example.com/mcp` |
| `NOTIMUX_TOKEN` | yes | notimux account bearer token (`ntmx_...`) |
| `NOTIMUX_TRANSPORT` | no | Default local transport: `auto`, `stream`, or `poll` |
| `NOTIMUX_HEARTBEAT_MS` | no | Requested push heartbeat (default `30000`) |
| `NOTIMUX_MAX_SUBSCRIPTIONS` | no | Local subscription cap for this profile (default `64`) |

## Hermes configuration

```yaml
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

`allow_gateway_injection` is needed only when a subscription targets an existing
Hermes session. Dedicated notimux sessions do not require it.

Optional adapter settings may also be written under the platform's `extra`
block:

```yaml
platforms:
  notimux:
    enabled: true
    extra:
      url: https://hooks.example.com/mcp
      token: ntmx_example_token
      default_transport: auto
      heartbeat_ms: 30000
      max_subscriptions: 64
```

Prefer environment variables for secrets. The YAML form is supported for users
who manage configuration declaratively.

## Subscription tool

`notimux_subscribe` accepts:

| Field | Required | Meaning |
| --- | --- | --- |
| `subscription_id` | yes | Stable local ID. Reuse updates that subscription. |
| `stream_id` | yes | notimux stream ID from `create_stream` |
| `event_name` | no | `github.webhook`, `stripe.webhook`, or `webhook.received` (default generic) |
| `target_kind` | yes | `session`, `current_session`, or `dedicated_session` |
| `target` | depends | Session key for `session`; label for `dedicated_session` |
| `transport` | no | `auto`, `stream`, or `poll` |
| `description` | no | Human/agent-readable note |
| `reset_cursor` | no | Discard this subscription's cursor and receipts |

### Update and rebinding

Reusing a `subscription_id` updates its source and target while preserving its
cursor unless `reset_cursor` is true.

For example, subscribing from a new session with:

```json
{
  "subscription_id": "repo-work",
  "stream_id": "strm_repo",
  "target_kind": "current_session"
}
```

rebinds `repo-work` to the new calling session and keeps the existing cursor.

### Unsubscribe

`notimux_unsubscribe` supports:

- `pause` — stop the worker, retain the subscription row and cursor.
- `remove` — delete the subscription row, cursor, and receipts.

## notimux management MCP server

To let the agent create upstream streams, configure notimux as a normal Hermes
MCP server:

```yaml
mcp_servers:
  notimux:
    url: ${NOTIMUX_URL}
    headers:
      Authorization: "Bearer ${NOTIMUX_TOKEN}"
```

Do **not** set Hermes's experimental `events: true` on that server for this
integration. The `hermes-notimux` platform owns local Events consumption.
