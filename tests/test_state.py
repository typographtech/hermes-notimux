from __future__ import annotations

import sqlite3

import pytest

from notimux.state import StateError, StateStore


@pytest.fixture()
def store(tmp_path):
    connection = sqlite3.connect(
        tmp_path / "state.db", check_same_thread=False
    )
    yield StateStore(connection)
    connection.close()


def test_upsert_and_update_preserves_cursor(store):
    record = store.upsert_subscription(
        subscription_id="repo",
        event_name="github.webhook",
        stream_id="strm_repo",
        target_kind="session",
        target_ref="ses_work",
    )
    assert record.status == "active"
    assert record.cursor is None

    store.record_delivery("repo", "evt_1", "cursor_1")
    updated = store.upsert_subscription(
        subscription_id="repo",
        event_name="github.webhook",
        stream_id="strm_repo",
        target_kind="session",
        target_ref="ses_other",
        transport="poll",
    )
    assert updated.cursor == "cursor_1"
    assert updated.last_event_id == "evt_1"
    assert updated.target_ref == "ses_other"


def test_upsert_reset_clears_cursor_and_receipts(store):
    store.upsert_subscription(
        subscription_id="triage",
        event_name="webhook.received",
        stream_id="strm_triage",
        target_kind="dedicated_session",
        target_ref="triage",
    )
    store.record_delivery("triage", "evt_old", "cursor_old")
    record = store.upsert_subscription(
        subscription_id="triage",
        event_name="webhook.received",
        stream_id="strm_triage",
        target_kind="dedicated_session",
        target_ref="triage",
        reset_cursor=True,
    )
    assert record.cursor is None
    assert store.receipt_seen("triage", "evt_old") is False


def test_invalid_ids_and_targets_are_rejected(store):
    with pytest.raises(StateError):
        store.upsert_subscription(
            subscription_id="Bad ID",
            event_name="webhook.received",
            stream_id="s",
            target_kind="session",
            target_ref="ses",
        )
    with pytest.raises(StateError):
        store.upsert_subscription(
            subscription_id="triage",
            event_name="webhook.received",
            stream_id="s",
            target_kind="dedicated_session",
            target_ref="not a label",
        )


def test_record_delivery_is_atomic_and_deduplicating(store):
    store.upsert_subscription(
        subscription_id="one",
        event_name="webhook.received",
        stream_id="strm",
        target_kind="session",
        target_ref="ses",
    )
    store.record_delivery("one", "evt", "cursor")
    store.record_delivery("one", "evt", "cursor")
    record = store.get_subscription("one")
    assert record.cursor == "cursor"
    assert record.last_event_id == "evt"
    assert store.receipt_seen("one", "evt") is True


def test_record_failure_updates_status_and_counter(store):
    store.upsert_subscription(
        subscription_id="one",
        event_name="webhook.received",
        stream_id="strm",
        target_kind="session",
        target_ref="ses",
    )
    store.record_failure("one", "target unavailable")
    record = store.get_subscription("one")
    assert record.status == "active"
    assert record.consecutive_failures == 1

    store.record_failure("one", "gone", terminal=True)
    record = store.get_subscription("one")
    assert record.status == "error"
    assert "gone" in (record.last_error or "")


def test_pause_and_remove(store):
    store.upsert_subscription(
        subscription_id="one",
        event_name="webhook.received",
        stream_id="strm",
        target_kind="session",
        target_ref="ses",
    )
    store.record_delivery("one", "evt", "cursor")
    paused = store.pause_subscription("one")
    assert paused is not None and paused.status == "stopped"
    assert store.get_subscription("one").cursor == "cursor"

    assert store.remove_subscription("one") is True
    assert store.get_subscription("one") is None
    assert store.receipt_seen("one", "evt") is False
