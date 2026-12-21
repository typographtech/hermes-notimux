from __future__ import annotations

import asyncio
import sqlite3

import pytest

from notimux.protocol import EventOccurrence, PollResult, StreamFrame
from notimux.state import StateStore
from notimux.subscriptions import SubscriptionWorker


class FakeClient:
    def __init__(self, results: list[PollResult]):
        self.results = list(results)
        self.calls: list[dict] = []

    async def poll(self, *, event_name, stream_id, cursor, max_events=1):
        self.calls.append(
            {
                "event_name": event_name,
                "stream_id": stream_id,
                "cursor": cursor,
                "max_events": max_events,
            }
        )
        return self.results.pop(0)


class FakeStreamClient:
    def __init__(self, frames: list[StreamFrame]):
        self.frames = list(frames)

    async def stream(self, *, event_name, stream_id, cursor, heartbeat_ms):
        for frame in self.frames:
            yield frame


class FakeCtx:
    def __init__(self, accepted=True):
        self.accepted = accepted
        self.injected: list[tuple[str, str]] = []

    def inject_message(self, content, *, role, session_key):
        self.injected.append((content, session_key))
        return self.accepted


class SequenceCtx:
    def __init__(self, outcomes: list[bool]):
        self.outcomes = list(outcomes)
        self.injected: list[tuple[str, str]] = []

    def inject_message(self, content, *, role, session_key):
        self.injected.append((content, session_key))
        return self.outcomes.pop(0)


@pytest.fixture()
def state(tmp_path):
    connection = sqlite3.connect(tmp_path / "state.db", check_same_thread=False)
    store = StateStore(connection)
    yield store
    connection.close()


def _worker(state, client, ctx, subscription_id="repo"):
    record = state.upsert_subscription(
        subscription_id=subscription_id,
        event_name="github.webhook",
        stream_id="strm_repo",
        target_kind="session",
        target_ref="ses_work",
        transport="poll",
    )
    return SubscriptionWorker(
        record=record,
        client=client,
        state=state,
        adapter=object(),
        plugin_ctx=ctx,
        target_lock=asyncio.Lock(),
        heartbeat_ms=1000,
    )


def _occurrence(event_id="evt_1") -> EventOccurrence:
    return EventOccurrence(
        event_id=event_id,
        name="github.webhook",
        timestamp="2026-12-21T00:00:00Z",
        data={"body": {"action": "opened"}},
    )


@pytest.mark.asyncio
async def test_poll_commits_cursor_only_after_target_accepts(state):
    client = FakeClient(
        [
            PollResult(
                events=(_occurrence(),),
                cursor="cursor_1",
                truncated=False,
                has_more=True,
                next_poll_ms=0,
            )
        ]
    )
    ctx = FakeCtx(accepted=True)
    worker = _worker(state, client, ctx)

    outcome = await worker.poll_once()
    assert outcome == "ok"
    record = state.get_subscription("repo")
    assert record.cursor == "cursor_1"
    assert record.last_event_id == "evt_1"
    assert len(ctx.injected) == 1
    assert ctx.injected[0][1] == "ses_work"
    assert client.calls[0]["cursor"] is None
    assert client.calls[0]["max_events"] == 1


@pytest.mark.asyncio
async def test_target_rejection_leaves_cursor_unchanged(state):
    client = FakeClient(
        [
            PollResult(
                events=(_occurrence(),),
                cursor="cursor_1",
                truncated=False,
                has_more=True,
                next_poll_ms=0,
            )
        ]
    )
    worker = _worker(state, client, FakeCtx(accepted=False))

    outcome = await worker.poll_once()
    assert outcome == "retry"
    record = state.get_subscription("repo")
    assert record.cursor is None
    assert record.last_event_id is None
    assert record.consecutive_failures == 1


@pytest.mark.asyncio
async def test_replayed_event_is_deduplicated_and_cursor_advances(state):
    state.upsert_subscription(
        subscription_id="repo",
        event_name="github.webhook",
        stream_id="strm_repo",
        target_kind="session",
        target_ref="ses_work",
        transport="poll",
    )
    state.record_delivery("repo", "evt_1", "cursor_0")

    client = FakeClient(
        [
            PollResult(
                events=(_occurrence(),),
                cursor="cursor_1",
                truncated=False,
                has_more=False,
                next_poll_ms=0,
            )
        ]
    )
    ctx = FakeCtx(accepted=True)
    worker = _worker(state, client, ctx)
    outcome = await worker.poll_once()

    assert outcome == "ok"
    assert ctx.injected == []
    record = state.get_subscription("repo")
    assert record.cursor == "cursor_1"


@pytest.mark.asyncio
async def test_truncated_poll_requires_control_notice_acceptance(state):
    client = FakeClient(
        [
            PollResult(
                events=(),
                cursor="cursor_gap",
                truncated=True,
                has_more=False,
                next_poll_ms=0,
            )
        ]
    )
    ctx = FakeCtx(accepted=True)
    worker = _worker(state, client, ctx)
    outcome = await worker.poll_once()

    assert outcome == "ok"
    assert len(ctx.injected) == 1
    assert '"kind":"notimux.control"' in ctx.injected[0][0]
    assert state.get_subscription("repo").cursor == "cursor_gap"


@pytest.mark.asyncio
async def test_rejected_truncation_control_does_not_advance_cursor(state):
    client = FakeClient(
        [
            PollResult(
                events=(),
                cursor="cursor_gap",
                truncated=True,
                has_more=False,
                next_poll_ms=0,
            )
        ]
    )
    worker = _worker(state, client, FakeCtx(accepted=False))
    outcome = await worker.poll_once()

    assert outcome == "retry"
    assert state.get_subscription("repo").cursor is None


@pytest.mark.asyncio
async def test_stream_processes_active_then_event_and_advances_cursor(state):
    client = FakeStreamClient(
        [
            StreamFrame(kind="active", cursor="active_cursor", heartbeat_ms=1000),
            StreamFrame(
                kind="event",
                event=_occurrence("evt_stream"),
                event_cursor="event_cursor",
            ),
        ]
    )
    ctx = FakeCtx(accepted=True)
    worker = _worker(state, client, ctx)
    outcome = await worker.stream_once()

    assert outcome == "closed"
    record = state.get_subscription("repo")
    assert record.cursor == "event_cursor"
    assert record.last_event_id == "evt_stream"
    assert len(ctx.injected) == 1


@pytest.mark.asyncio
async def test_control_receipt_does_not_advance_past_unadmitted_event(state):
    truncated_with_event = PollResult(
        events=(_occurrence("evt_pending"),),
        cursor="event_cursor",
        truncated=True,
        has_more=True,
        next_poll_ms=0,
    )
    client = FakeClient([truncated_with_event, truncated_with_event])
    # Control notice accepted, occurrence rejected, then occurrence rejected
    # again on replay (the already-recorded control receipt is not re-injected).
    ctx = SequenceCtx([True, False, False])
    worker = _worker(state, client, ctx)

    assert await worker.poll_once() == "retry"
    assert state.receipt_seen(
        "repo", "notimux.control.truncated.event_cursor"
    )
    assert state.get_subscription("repo").cursor is None

    # On replay the control receipt is recognized, but the still-unadmitted
    # occurrence keeps the cursor behind the event.
    assert await worker.poll_once() == "retry"
    assert state.get_subscription("repo").cursor is None
    assert state.get_subscription("repo").last_event_id is None
