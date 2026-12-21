# Contributing

Thanks for improving `hermes-notimux`.

## Development setup

```bash
git clone https://github.com/typographtech/hermes-notimux.git
cd hermes-notimux
uv sync
```

## Tests

```bash
uv run python -m pytest -q
uv run python -m compileall -q .
```

The protocol, state, target, and subscription layers are tested without Hermes.
Adapter and tool integration against Hermes requires a local Hermes checkout and
is part of the Phase 3 hardening work.

## Hermes-side validation

With Hermes installed:

```bash
hermes plugins validate /path/to/hermes-notimux --install-deps
hermes plugins doctor /path/to/hermes-notimux
```

Try a local install without overwriting an existing plugin:

```bash
hermes plugins install /path/to/hermes-notimux --force
```

## Architectural review

Every change is reviewed against [`AGENTS.md`](AGENTS.md). The most important
questions are:

- Did any code inspect notification content to make a routing or trust choice?
- Does every cursor advance follow confirmed Hermes admission?
- Can one target's failure block or corrupt another subscription?
- Does any change add an inbound listener or public endpoint?
- Are credentials still read through Hermes's profile-scoped secret mechanism?
- Are only documented Hermes plugin APIs used?

## Commit style

Use concise, imperative subjects:

```text
Add per-target admission locks
Fix poll cursor commit after rejected control notice
Document session rebinding semantics
```

Keep each pull request focused. Include tests for behavior changes.

## Security reports

Do not open public issues for vulnerabilities. See [SECURITY.md](SECURITY.md).
