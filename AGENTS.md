# AGENTS.md

Development instructions for coding agents working on `hermes-notimux`.

## Architectural invariants

1. **The connector is content-blind.** Do not inspect commit messages, PR
   titles, Stripe payloads, or any other occurrence content to decide trust,
   relevance, routing, tool access, or safety.
2. **The connector is routing-neutral.** There is no default session
   destination. Every subscription stores an explicit target chosen by the
   agent or operator.
3. **One local subscription is one source, one target, and one cursor.** Fan-out
   is represented as multiple subscriptions to the same notimux stream, never
   by coupling several targets to one acknowledgement path.
4. **Cursor advancement follows confirmed delivery.** Persist a cursor only
   after Hermes has accepted the occurrence into the target session. Receiving
   a frame from notimux is not delivery.
5. **Delivery is at-least-once.** Do not pretend exactly-once across the
   notimux/Hermes process boundary. Deduplicate ordinary replays by
   `(subscription_id, eventId)` and document any crash windows.
6. **Transport control notices are not upstream events.** A truncation or
   termination notice must carry an explicit connector control type and must
   never masquerade as a GitHub or Stripe occurrence.
7. **No inbound network listener.** The plugin only makes outbound HTTPS calls
   to notimux. Never add a webhook listener to this repository.
8. **No connector-authored task policy.** Do not turn payloads into prompts such
   as "review this PR." The subscription's target and any agent-owned
   instructions determine what the agent does with an occurrence.
9. **Use documented Hermes plugin APIs only.** Do not import, wrap, or patch
   private Hermes internals.
10. **Credentials stay profile-scoped.** Read `NOTIMUX_URL` and `NOTIMUX_TOKEN`
    through Hermes's secret-scope path. Never write tokens to state, logs, event
    text, or tool results.

## Implementation rules

- Keep the protocol layer (`protocol.py`, `client.py`) independent of Hermes.
- Keep target delivery (`targets.py`) independent of MCP Events transport.
- Keep durable state (`state.py`) independent of HTTP and Hermes.
- Test protocol behavior against real notimux semantics documented in the local
  `typograph/notimux` checkout or its published agent guide.
- Test adapter behavior against the documented Hermes platform-plugin contract.
- Preserve exact occurrence fields when rendering event text. Do not truncate,
   rewrite, sanitize, or editorialize payloads.
- Surface transport failures in subscription status. Never silently drop events.
- Treat a missing or unroutable target as a routing error, never as a reason to
  redirect events to a different session.

## Common commands

```bash
python -m pytest -q
python -m compileall .
```

Hermes-side checks, once a Hermes checkout is available locally:

```bash
hermes plugins validate /path/to/hermes-notimux --install-deps
hermes plugins doctor /path/to/hermes-notimux
```
