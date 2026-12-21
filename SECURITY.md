# Security policy

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting on the
`typographtech/hermes-notimux` repository. Do not open a public issue for a
suspected vulnerability.

Include:

- The commit or release you tested.
- Reproduction steps.
- The affected component (client, state, target delivery, adapter, or tools).
- Any logs with credentials and payloads redacted.

## Security model

### What this plugin protects

- Outbound-only network access to the configured notimux MCP endpoint.
- Profile-scoped credential reads through Hermes's secret mechanism.
- No inbound HTTP, webhook, or tunnel listener.
- No credentials in state, logs, event text, or tool output.
- At-least-once delivery with explicit cursor and receipt state.
- Routing errors that never silently redirect events to another session.
- Transport control notices that never masquerade as upstream events.

### What this plugin deliberately does not decide

A valid upstream signature authenticates the sender. It does not make a PR
title, commit message, issue body, or payment payload truthful or safe. The
plugin does not inspect content for trust, relevance, routing, or tool access.
Those judgments belong to Hermes's agent, tools, approvals, memory, and sandbox
configuration.

### Operator responsibilities

- Keep `NOTIMUX_TOKEN` profile-scoped and rotate it through notimux when needed.
- Grant `allow_gateway_injection` only to this plugin if you trust its source.
- Apply Hermes's own approval, tool, and sandbox policy for unattended runs.
- Use HTTPS for the notimux endpoint in production.
- Follow Hermes guidance for sandboxing agents that act on untrusted text.
