# Contributing

This is a transitional bridge with a deliberately frozen scope (see
[README.md](README.md)). Contributions that add transport, replay, or
admission correctness are welcome; contributions that add target
abstractions, management tools, or a feature roadmap are out of scope.

## Development

```bash
uv sync --extra dev
uv run --extra dev python -m pytest -q
uv run --extra dev ruff check .
python -m compileall .
```

## Live testing

Unit tests never fake a Hermes context as readiness evidence. Real behavior
is proven against:

1. **A real notimux** — run one locally from the `typograph/notimux`
   checkout (`go run ./cmd/notimux serve ...`), mint a token with
   `POST /v1/agents`, and drive `scripts/notimux_smoke.py`. Record the run
   under `docs/live-runs/` with date, versions, commands, and observed
   results — actual results, not a checklist.

2. **A pinned Hermes release** — `hermes plugins validate` and
   `hermes plugins doctor`, then the manual gate list in `docs/live-runs/`
   (visible occurrence, busy-session retries, restart and `SIGKILL`
   recovery, truncation, revocation, deletion, idle shutdown).

The commit boundary — "no cursor advancement without restart-durable
admission" — is only ever established by the restart gates. If it fails, stop
and report the gap; do not add local queuing to hide it.
