# Integration tests

These scenarios require a real notimux binary and a real Hermes checkout. They
are intentionally separate from the repository's fast unit suite.

## Phase 0: wire interoperability

1. Start a disposable notimux server:

   ```bash
   cd ../notimux
   go run ./cmd/notimux serve \
     --addr 127.0.0.1:18080 \
     --base-url http://127.0.0.1:18080
   ```

2. Register a test account and create a generic stream using notimux's MCP
   management tools or REST API.

3. Run the plugin's client against the endpoint and verify:

   - `server/discover` negotiates protocol revision `2026-07-28`.
   - `events/list` returns the three catalog entries.
   - A null-cursor `events/poll` starts at the tail.
   - `events/stream` sends `active`, then live events and heartbeats.
   - Required headers are accepted: `Mcp-Method`, `Mcp-Name`,
     `Mcp-Protocol-Version`, and per-request `_meta`.
   - `NotFound`, `Forbidden`, and header-mismatch errors are surfaced without
     leaking the token.

## Phase 1: admission and cursor behavior

With a real Hermes checkout and a fake or local model:

1. Enable the plugin and platform.
2. Create a dedicated-session subscription.
3. Send a generic webhook delivery to the notimux stream.
4. Verify the occurrence appears in the dedicated Hermes session.
5. Restart Hermes while the session is busy.
6. Confirm the worker resumes from the last accepted cursor and ordinary
   duplicates are suppressed.

## Phase 2: push failure matrix

- Stop and restart notimux.
- Put the laptop-side connection through a buffering proxy.
- Revoke the notimux token.
- Delete the upstream stream.
- Force retention truncation.
- Verify reconnect, fallback, terminal status, and explicit control notices.

Record each live run with date, versions, commands, and observed behavior in a
new file under this directory.
