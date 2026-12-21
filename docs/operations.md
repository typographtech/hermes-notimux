# Operations

## Where state lives

Subscription state is stored by Hermes plugin storage for the active profile:

```text
<HERMES_HOME>/plugin-data/notimux/data.db
```

The database contains subscription definitions, opaque cursors, event receipts,
and status. It never contains occurrence payloads or credentials.

## Startup behavior

1. The notimux platform adapter reads profile-scoped credentials.
2. It opens the plugin state database.
3. It performs the notimux `server/discover` handshake.
4. It starts one worker for every subscription with status `active`.
5. Each worker resumes from that subscription's last accepted cursor.

A subscription that was previously paused remains stopped until it is
resubscribed.

## Laptop sleep and offline behavior

While Hermes is offline, notimux retains events according to its retention
policy. On reconnect:

- A subscription with a cursor resumes from that cursor.
- A subscription with no cursor starts from now, matching notimux semantics.
- If retention evicted positions before the cursor, notimux reports truncation
  and the plugin delivers an explicit `notimux.control` notice.

## Inspecting health

From any Hermes session:

```text
notimux_status
notimux_list_subscriptions
```

`notimux_status` reports:

- Connection state.
- Default transport.
- Heartbeat and subscription caps.
- Active worker count.
- Per-subscription transport, failure count, and last activity.
- Last recorded state error.

## Common conditions

### `notimux platform is not connected`

The gateway is not running, the platform is disabled, or discovery failed.
Check:

```bash
hermes gateway status
```

and the gateway log for `notimux`.

### `Forbidden` or `NotFound` terminal status

The token lost access, the stream was deleted, or the event name does not match
the stream source. The worker stops and the subscription status becomes
`error`. Rebind or recreate the subscription after fixing the upstream stream.

### Session target never advances

For existing-session targets, verify:

```yaml
plugins:
  entries:
    notimux:
      allow_gateway_injection: true
```

A missing permission or deleted session leaves the cursor unchanged rather than
dropping events.

### Push keeps falling back to poll

This is expected under proxies or transient VPS restarts. `auto` transport
continues delivery with one-event polls and retries push after the stream error.
Persistent fallback may indicate an intermediary buffering SSE; check the
reverse proxy's response buffering and read timeout settings.

### Reset a subscription's position

Use `notimux_subscribe` with the same `subscription_id` and `reset_cursor:
true`. This discards the old cursor and receipts. A null cursor starts from
now; it does not replay retained history.

## Backups

Back up Hermes's plugin-data directory with the rest of the profile. Rebuilding
subscription state is also safe: recreate subscriptions with `reset_cursor: true`
and they will begin from the current notimux tail.
