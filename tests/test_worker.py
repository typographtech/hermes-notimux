from __future__ import annotations

import asyncio
import contextlib
import time

import pytest

import notimux.worker as worker_module
from notimux.client import NotimuxClientError, NotimuxJsonRpcError
from notimux.protocol import PollResult, StreamFrame
from notimux.state import JsonState, StateError
from notimux.worker import StreamWorker

STREAM = "strm_test"


# -- test doubles -----------------------------------------------------------


class FakeAdmission:
    def __init__(self):
        self.calls: list[str] = []
        self._refuse: set[str] = set()
        self.refuse_all = False

    def refuse(self, message_id: str) -> None:
        self._refuse.add(message_id)

    async def __call__(self, *, text: str, message_id: str, raw: dict) -> bool:
        self.calls.append(message_id)
        if self.refuse_all or message_id in self._refuse:
            return False
        return True


def event_frame(event_id: str, cursor: str) -> StreamFrame:
    from notimux.protocol import EventOccurrence

    return StreamFrame(
        kind="event",
        event=EventOccurrence(
            event_id=event_id,
            name="webhook.received",
            timestamp="2026-12-23T00:00:00Z",
            data={"body": {"hello": "world"}},
        ),
        event_cursor=cursor,
    )


def active_frame(cursor: str, heartbeat_ms: int = 30000) -> StreamFrame:
    return StreamFrame(kind="active", cursor=cursor, heartbeat_ms=heartbeat_ms)


def heartbeat_frame(cursor: str) -> StreamFrame:
    return StreamFrame(kind="heartbeat", cursor=cursor)


def terminated_frame(code: int = -32024) -> StreamFrame:
    return StreamFrame(
        kind="terminated", error={"code": code, "message": "Forbidden"}
    )


def poll_result(*, events=(), cursor: str, truncated: bool = False,
                next_poll_ms: int = 10) -> PollResult:
    return PollResult(
        events=tuple(events),
        cursor=cursor,
        truncated=truncated,
        has_more=False,
        next_poll_ms=next_poll_ms,
    )


def event_occurrence(event_id: str):
    from notimux.protocol import EventOccurrence

    return EventOccurrence(
        event_id=event_id,
        name="webhook.received",
        timestamp="2026-12-23T00:00:00Z",
        data={"body": {"hello": "world"}},
    )


class FakeClient:
    """Scripted stand-in for NotimuxClient.

    ``polls`` and ``stream_scripts`` are consumed in order; once exhausted,
    polls return empty results with fresh cursors and streams go idle
    (mimicking a silent server, which the worker treats as failure).
    """

    def __init__(self, *, polls=(), stream_scripts=(), stream_error=None):
        self._polls = list(polls)
        self._stream_scripts = list(stream_scripts)
        self._stream_error = stream_error
        self.poll_calls: list[str | None] = []
        self.stream_calls: list[dict] = []

    async def poll(self, *, event_name, stream_id, cursor):
        self.poll_calls.append(cursor)
        if self._polls:
            item = self._polls.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        # A real server would keep serving the next unacknowledged event;
        # once a script is exhausted the stream is genuinely empty, so the
        # tail cursor is stable rather than ever-increasing.
        return poll_result(cursor="empty-tail")

    def stream(self, *, event_name, stream_id, cursor, heartbeat_ms):
        self.stream_calls.append(
            {"cursor": cursor, "heartbeat_ms": heartbeat_ms}
        )
        if self._stream_error is not None:
            raise self._stream_error
        if self._stream_scripts:
            script = self._stream_scripts.pop(0)
            if isinstance(script, Exception):
                raise script

            async def gen():
                for frame in script:
                    yield frame
                raise NotimuxClientError("stream went idle")

            return gen()

        async def idle():
            raise NotimuxClientError("stream went idle")
            yield  # pragma: no cover

        return idle()


class BusyThenFree:
    """Admission that refuses the first N attempts per message id."""

    def __init__(self, *, refuse_first: dict[str, int] | None = None):
        self.refuse_first = refuse_first or {}
        self.calls: list[str] = []

    async def __call__(self, *, text: str, message_id: str, raw: dict) -> bool:
        self.calls.append(message_id)
        seen = sum(1 for call in self.calls if call == message_id)
        return seen > self.refuse_first.get(message_id, 0)


class FailingCursorState(JsonState):
    """Accepts receipts but refuses every cursor commit."""

    def commit(self, stream_id, **kwargs):
        if kwargs.get("set_cursor"):
            raise StateError("disk on fire")
        return super().commit(stream_id, **kwargs)


async def drive(worker, condition, *, timeout=3.0):
    """Run the worker until ``condition()`` is true, then stop it.

    Safe to call again on the same worker (phased tests): the stop event is
    cleared so ``run()`` restarts from the persisted position.
    """

    worker._stopped.clear()
    task = asyncio.create_task(worker.run())
    deadline = time.monotonic() + timeout
    try:
        while not condition():
            if task.done():
                raise AssertionError(
                    f"worker exited before condition; status={worker.status()}"
                )
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"condition not met within {timeout}s; status={worker.status()}"
                )
            await asyncio.sleep(0.01)
    finally:
        worker.stop()
        with contextlib.suppress(asyncio.CancelledError, TimeoutError):
            await asyncio.wait_for(task, timeout=1.0)


@pytest.fixture(autouse=True)
def fast_backoff(monkeypatch):
    monkeypatch.setattr(worker_module, "BACKOFF_MIN_S", 0.01)
    monkeypatch.setattr(worker_module, "BACKOFF_MAX_S", 0.05)


def make_worker(client, state, admit, **kwargs):
    kwargs.setdefault("transport", "poll")
    kwargs.setdefault("recovery_cooldown_s", 1.0)
    return StreamWorker(
        client=client, state=state, stream_id=STREAM, admit=admit, **kwargs
    )# -- cursor and admission ---------------------------------------------------


async def test_null_cursor_handshake_starts_at_tail(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(polls=[poll_result(cursor="c1")])
    worker = make_worker(client, state, FakeAdmission())

    await drive(worker, lambda: len(client.poll_calls) >= 2)

    # The first poll carried no cursor (start from now) and the second
    # resumed from exactly the cursor the first one returned.
    assert client.poll_calls[0] is None
    assert client.poll_calls[1] == "c1"


async def test_admitted_occurrence_advances_cursor_and_persists_receipt(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    client = FakeClient(
        polls=[poll_result(cursor="c1"), poll_result(events=[evt], cursor="c2")]
    )
    admit = FakeAdmission()
    worker = make_worker(client, state, admit)

    await drive(worker, lambda: state.stream_state(STREAM)["cursor"] == "c2")

    snapshot = state.stream_state(STREAM)
    assert snapshot["cursor"] == "c2"
    assert snapshot["recent_event_ids"] == ["evt_1"]
    assert admit.calls == ["evt_1"]


async def test_refused_admission_retries_without_advancing_or_dropping(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    repeated = poll_result(events=[evt], cursor="c2")
    # The server keeps serving the next unacknowledged occurrence.
    client = FakeClient(polls=[poll_result(cursor="c1")] + [repeated] * 10)
    admit = FakeAdmission()
    admit.refuse("evt_1")
    worker = make_worker(client, state, admit)

    def refused_thrice():
        return admit.calls.count("evt_1") >= 3

    await drive(worker, refused_thrice)

    # Cursor never advanced past the unadmitted occurrence.
    assert state.stream_state(STREAM)["cursor"] == "c1"
    assert state.stream_state(STREAM)["recent_event_ids"] == []
    # The occurrence was retried, never dropped.
    assert admit.calls == ["evt_1", "evt_1", "evt_1"]

    # Recovery: the session frees up and the same occurrence goes through.
    admit._refuse.clear()
    await drive(worker, lambda: "evt_1" in state.stream_state(STREAM)["recent_event_ids"])
    assert state.stream_state(STREAM)["cursor"] == "c2"


async def test_duplicate_replay_is_suppressed(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    client = FakeClient(
        polls=[
            poll_result(cursor="c1"),
            poll_result(events=[evt], cursor="c2"),
            poll_result(events=[evt], cursor="c2"),
        ]
    )
    admit = FakeAdmission()
    worker = make_worker(client, state, admit)

    def seen_twice():
        return len(client.poll_calls) >= 3

    await drive(worker, seen_twice)

    assert admit.calls == ["evt_1"]  # admitted exactly once
    assert state.stream_state(STREAM)["cursor"] == "c2"


async def test_empty_poll_advances_cursor_safely(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(polls=[poll_result(cursor="c1"), poll_result(cursor="c2")])
    admit = FakeAdmission()
    worker = make_worker(client, state, admit)

    await drive(worker, lambda: state.stream_state(STREAM)["cursor"] == "c2")
    assert admit.calls == []


async def test_resumed_cursor_polls_from_exact_position(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    state.commit(STREAM, set_cursor=True, cursor="c9")
    client = FakeClient()
    worker = make_worker(client, state, FakeAdmission())

    await drive(worker, lambda: len(client.poll_calls) >= 1)
    assert client.poll_calls[0] == "c9"


async def test_failed_persistence_leaves_position_unchanged(tmp_path):
    state = FailingCursorState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    client = FakeClient(polls=[poll_result(events=[evt], cursor="c2")])
    admit = FakeAdmission()
    worker = make_worker(client, state, admit)

    def kept_polling():
        return len(client.poll_calls) >= 3

    await drive(worker, kept_polling)

    # The cursor commit failed, so the in-memory position never moved. The
    # receipt is durably stored, so the replayed occurrence is not
    # re-admitted within this run; a restart resumes and advances past it.
    assert worker.cursor is None
    assert state.stream_state(STREAM)["cursor"] is None
    assert admit.calls == ["evt_1"]


async def test_heartbeat_timeout_wakes_worker(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[[active_frame("c1"), heartbeat_frame("c1")]],
    )
    worker = make_worker(client, state, FakeAdmission(), transport="stream")

    def failed_once():
        return worker.status()["consecutive_failures"] >= 1

    await drive(worker, failed_once)

    assert worker.cursor == "c1"
    assert not worker.terminal


async def test_cancellation_finishes_promptly(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[[active_frame("c1")]],
    )
    worker = make_worker(client, state, FakeAdmission(), transport="stream")
    task = asyncio.create_task(worker.run())

    await asyncio.sleep(0.05)
    start = time.monotonic()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=1.0)
    assert time.monotonic() - start < 1.0


async def test_stop_lands_promptly_on_live_heartbeat_stream(tmp_path):
    """A stop request must end the worker even while heartbeats keep the
    SSE connection alive — the pre-fix bug hung such a worker forever."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    frames = [active_frame("c1")] + [heartbeat_frame("c1")] * 100
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[frames, frames],
    )
    worker = make_worker(client, state, FakeAdmission(), transport="stream")
    task = asyncio.create_task(worker.run())

    await asyncio.sleep(0.05)
    worker.stop()
    start = time.monotonic()
    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
        await asyncio.wait_for(task, timeout=2.0)
    assert time.monotonic() - start < 2.0
    assert not worker.terminal
    assert worker.status()["mode"] == "stopped"


# -- transport state machine ------------------------------------------------


async def test_stream_failure_falls_back_to_poll_and_returns_after_active(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    client = FakeClient(
        polls=[poll_result(cursor="c1"), poll_result(events=[evt], cursor="c2")],
        stream_scripts=[
            NotimuxClientError("connection refused"),  # initial stream: failure
            [active_frame("c2"), heartbeat_frame("c2")],  # probe: valid active
            NotimuxClientError("still down"),  # post-switch failure: poll again
        ],
    )
    admit = FakeAdmission()
    worker = make_worker(client, state, admit, transport="auto",
                         recovery_cooldown_s=0.02)

    def probe_used():
        return len(client.stream_calls) >= 3 and len(client.poll_calls) >= 3

    await drive(worker, probe_used, timeout=5.0)

    # Stream failed -> poll mode resumed from the exact same cursor ->
    # the occurrence was admitted -> the probe saw a valid active frame ->
    # back to stream, which failed again -> polling continues.
    assert admit.calls == ["evt_1"]
    assert client.poll_calls[1] == "c1"
    assert "evt_1" in state.stream_state(STREAM)["recent_event_ids"]


async def test_failed_probe_keeps_polling_from_unchanged_cursor(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[
            NotimuxClientError("connection refused"),
            NotimuxClientError("still refused"),
        ],
    )
    worker = make_worker(client, state, FakeAdmission(), transport="auto",
                         recovery_cooldown_s=0.02)

    def kept_polling():
        return len(client.stream_calls) >= 3 and len(client.poll_calls) >= 4

    await drive(worker, kept_polling, timeout=5.0)

    # Every stream attempt failed before an active frame, so the worker
    # never switched modes and kept polling from its own cursor.
    assert client.poll_calls[1] == "c1"


async def test_stream_mode_event_and_heartbeat_cursor_rules(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[
            [
                active_frame("c1"),
                event_frame("evt_1", "c2"),
                heartbeat_frame("c9"),  # heartbeat cursor must be ignored
                event_frame("evt_2", "c4"),
            ]
        ],
    )
    admit = FakeAdmission()
    worker = make_worker(client, state, admit, transport="stream")

    def both_admitted():
        return set(admit.calls) == {"evt_1", "evt_2"}

    await drive(worker, both_admitted)

    assert worker.cursor == "c4"  # heartbeat cursor c9 was never adopted
    assert state.stream_state(STREAM)["cursor"] == "c4"


async def test_stream_refusal_stops_consumption_and_replays(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[
            [active_frame("c1"), event_frame("evt_1", "c2")],
            [active_frame("c1"), event_frame("evt_1", "c2"),
             event_frame("evt_2", "c3")],
        ],
    )
    admit = BusyThenFree(refuse_first={"evt_1": 1})
    worker = make_worker(client, state, admit, transport="stream")

    def recovered():
        return set(admit.calls) == {"evt_1", "evt_2"}

    await drive(worker, recovered)

    # evt_1 was refused once, then replayed from the unchanged cursor and
    # admitted; evt_2 was neither dropped nor merged.
    assert admit.calls.count("evt_1") == 2
    assert admit.calls.count("evt_2") == 1
    assert "evt_2" in state.stream_state(STREAM)["recent_event_ids"]


async def test_two_occurrences_behind_busy_session_are_not_dropped(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt_1 = event_occurrence("evt_1")
    evt_2 = event_occurrence("evt_2")
    client = FakeClient(
        polls=[
            poll_result(cursor="c1"),
            poll_result(events=[evt_1], cursor="c2"),
            poll_result(events=[evt_1], cursor="c2"),  # replay while busy
            poll_result(events=[evt_1], cursor="c2"),
            poll_result(events=[evt_2], cursor="c3"),
        ]
    )
    admit = BusyThenFree(refuse_first={"evt_1": 2})
    worker = make_worker(client, state, admit)

    def both_through():
        return "evt_2" in admit.calls

    await drive(worker, both_through)

    # evt_1 was refused twice and admitted on the third attempt; evt_2 was
    # delivered after it, exactly once, never merged into evt_1.
    assert admit.calls.count("evt_1") == 3
    assert admit.calls.count("evt_2") == 1
    receipts = state.stream_state(STREAM)["recent_event_ids"]
    assert "evt_1" in receipts and "evt_2" in receipts


# -- truncation, revocation, deletion ---------------------------------------


async def test_truncation_never_advances_past_unadmitted_occurrence(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    truncated = poll_result(events=[evt], cursor="c2", truncated=True)
    client = FakeClient(polls=[poll_result(cursor="c1")] + [truncated] * 6)
    admit = FakeAdmission()
    admit.refuse("evt_1")
    worker = make_worker(client, state, admit)

    def refusal_retried():
        return admit.calls.count("evt_1") >= 2

    await drive(worker, refusal_retried)

    # The truncation control was delivered, but the cursor never advanced
    # past the unadmitted occurrence.
    control_id = "notimux.control.truncated.c2"
    assert control_id in admit.calls
    assert state.stream_state(STREAM)["cursor"] == "c1"


async def test_truncation_control_advances_after_admission(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    truncated = poll_result(cursor="c2", truncated=True)
    client = FakeClient(polls=[poll_result(cursor="c1"), truncated])
    admit = FakeAdmission()
    worker = make_worker(client, state, admit)

    def advanced():
        return state.stream_state(STREAM)["cursor"] == "c2"

    await drive(worker, advanced)
    assert "notimux.control.truncated.c2" in admit.calls


async def test_revoked_token_is_terminal_without_cursor_advance(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    state.commit(STREAM, set_cursor=True, cursor="c1")
    client = FakeClient(polls=[NotimuxJsonRpcError(-32024, "Forbidden")])
    worker = make_worker(client, state, FakeAdmission())

    task = asyncio.create_task(worker.run())
    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
        await asyncio.wait_for(task, timeout=2.0)

    assert worker.terminal
    assert worker.cursor == "c1"
    assert "Forbidden" in (state.stream_state(STREAM)["last_error"] or "")


async def test_deleted_stream_is_terminal(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(polls=[NotimuxJsonRpcError(-32023, "NotFound")])
    worker = make_worker(client, state, FakeAdmission())

    task = asyncio.create_task(worker.run())
    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
        await asyncio.wait_for(task, timeout=2.0)

    assert worker.terminal


async def test_stream_terminated_is_terminal_with_control_notice(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    client = FakeClient(
        polls=[poll_result(cursor="c1")],
        stream_scripts=[[active_frame("c1"), terminated_frame()]],
    )
    admit = FakeAdmission()
    worker = make_worker(client, state, admit, transport="stream")

    task = asyncio.create_task(worker.run())
    with contextlib.suppress(asyncio.CancelledError, TimeoutError):
        await asyncio.wait_for(task, timeout=2.0)

    assert worker.terminal
    assert any(call.startswith("notimux.control.terminated") for call in admit.calls)
    assert worker.cursor == "c1"


# -- bounded admission retries ----------------------------------------------


async def test_refusal_limit_terminal_stops_worker(tmp_path):
    """A persistently refused occurrence must not retry forever: past the
    per-event budget the worker stops loudly, the cursor never advances, and
    the occurrence stays unacknowledged in notimux."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    repeated = poll_result(events=[evt], cursor="c2")
    client = FakeClient(polls=[poll_result(cursor="c1")] + [repeated] * 10)
    admit = FakeAdmission()
    admit.refuse_all = True
    worker = make_worker(client, state, admit, max_retries=3)

    await drive(worker, lambda: worker.terminal)

    assert admit.calls.count("evt_1") == 3  # exactly the budget, then stop
    snapshot = state.stream_state(STREAM)
    assert snapshot["cursor"] == "c1"  # never advanced past it
    assert snapshot["recent_event_ids"] == []
    assert "evt_1" in (snapshot["last_error"] or "")
    assert "unacknowledged" in (snapshot["last_error"] or "")
    assert worker.status()["admission_retries"] == {"evt_1": 3}


async def test_refusal_counts_are_per_event_and_clear_on_acceptance(tmp_path):
    """The budget is per event id, not a global counter, and a successful
    admission clears the count for that event."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    evt_1 = event_occurrence("evt_1")
    evt_2 = event_occurrence("evt_2")
    client = FakeClient(
        polls=[
            poll_result(cursor="c1"),
            poll_result(events=[evt_1], cursor="c2"),  # refused once
            poll_result(events=[evt_1], cursor="c2"),  # admitted
            poll_result(events=[evt_2], cursor="c3"),  # refused once
            poll_result(events=[evt_2], cursor="c3"),  # admitted
        ]
    )
    admit = BusyThenFree(refuse_first={"evt_1": 1, "evt_2": 1})
    worker = make_worker(client, state, admit, max_retries=2)

    def both_admitted():
        receipts = state.stream_state(STREAM)["recent_event_ids"]
        return "evt_1" in receipts and "evt_2" in receipts

    await drive(worker, both_admitted)

    # Two total refusals would trip a global counter of 2; per-event counts
    # and acceptance clearing keep the worker healthy.
    assert not worker.terminal
    assert worker._refusal_counts == {}
    assert state.stream_state(STREAM)["cursor"] == "c3"


class _PermanentRefusal(Exception):
    reason = "not_found"


class _RaisingAdmission:
    def __init__(self, exc):
        self.exc = exc
        self.calls: list[str] = []
        self.raise_first = 0

    async def __call__(self, *, text: str, message_id: str, raw: dict) -> bool:
        self.calls.append(message_id)
        if len(self.calls) <= self.raise_first:
            raise self.exc
        return True


async def test_permanent_refusal_stops_worker_immediately(tmp_path):
    """A refusal reason that backoff cannot fix (not_found, invalid_params)
    terminal-stops on the first attempt instead of burning the budget."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    repeated = poll_result(events=[evt], cursor="c2")
    client = FakeClient(polls=[poll_result(cursor="c1")] + [repeated] * 3)
    admit = _RaisingAdmission(_PermanentRefusal("session gone"))
    admit.raise_first = 10  # every attempt raises
    worker = make_worker(client, state, admit)

    await drive(worker, lambda: worker.terminal)

    assert admit.calls == ["evt_1"]  # one attempt only
    assert "not_found" in (state.stream_state(STREAM)["last_error"] or "")
    assert state.stream_state(STREAM)["cursor"] == "c1"


async def test_transient_admission_exception_retries_then_recovers(tmp_path):
    """Raised refusals (drain windows, session_busy, queue_full) are counted
    toward the budget and retried; the worker neither crashes nor stops."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    evt = event_occurrence("evt_1")
    client = FakeClient(
        polls=[poll_result(cursor="c1")] + [poll_result(events=[evt], cursor="c2")] * 5
    )
    admit = _RaisingAdmission(RuntimeError("gateway is draining"))
    admit.raise_first = 2
    worker = make_worker(client, state, admit, max_retries=5)

    def admitted():
        return "evt_1" in state.stream_state(STREAM)["recent_event_ids"]

    await drive(worker, admitted)

    assert admit.calls.count("evt_1") == 3  # two raised refusals, then accepted
    assert not worker.terminal
    assert state.stream_state(STREAM)["cursor"] == "c2"
    assert worker._refusal_counts == {}


async def test_control_refusal_is_capped_identically(tmp_path):
    """A refused truncation control is bounded by the same per-event budget."""

    state = JsonState(tmp_path / "s.json")
    state.load()
    truncated = poll_result(cursor="c2", truncated=True)
    client = FakeClient(polls=[poll_result(cursor="c1")] + [truncated] * 6)
    admit = FakeAdmission()
    admit.refuse_all = True
    worker = make_worker(client, state, admit, max_retries=2)

    await drive(worker, lambda: worker.terminal)

    control_id = "notimux.control.truncated.c2"
    assert admit.calls.count(control_id) == 2
    assert state.stream_state(STREAM)["cursor"] == "c1"
    assert control_id in (state.stream_state(STREAM)["last_error"] or "")
