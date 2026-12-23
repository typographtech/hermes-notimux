# Security

## Threat model

notimux occurrences are **untrusted input**. A dedicated session does not, by
itself, make them safe: any webhook payload that reaches the stream is
delivered verbatim as structured JSON into the Hermes session. The bridge is
content-blind by construction — it never classifies, filters, or follows
payload content — but blindness is not a defense for the *consumer*.

The other direction is handled by notimux: payloads are stored and relayed
opaque, and the bridge never parses them.

## Required configuration posture

**Restricted (default) configuration:**

- dedicated notimux session only;
- no shell or terminal;
- no filesystem writes;
- no credential access;
- only specifically required read tools;
- no autonomous external messaging; agent responses remain in session history.

**Operator-approved outbound configuration:**

- retain the same restrictions unless a capability is specifically required;
- explicitly approve any outbound delivery through a supported Hermes
  mechanism;
- require human approval or another explicit outbound policy;
- complete a hostile-payload test before describing unattended external
  action as usable.

Do not assume an agent-callable `send_message` tool exists; verify the exact
mechanism against the pinned Hermes release before documenting any outbound
recipe. WhatsApp or any other external action is outside this bridge's
readiness gate.

## Credential hygiene

- `NOTIMUX_URL` and `NOTIMUX_TOKEN` are read through Hermes's profile-scoped
  secret path, never from raw process environment by the adapter.
- Tokens are never written to state, logs, event text, or tool results; the
  client never follows redirects so the bearer token cannot leak into a
  redirect target, and error paths print response bodies, not credentials.
- The JSON state file contains only cursors, capped event ids, and short
  error strings.

## Network posture

The bridge opens no inbound listener. It makes only outbound HTTPS (or
explicitly configured local HTTP) calls to the notimux MCP endpoint. Revoked
tokens and deleted streams surface as terminal worker status, never as
silent event loss.

## Reporting

Report security issues privately to the maintainers rather than opening a
public issue.
