from __future__ import annotations

import json
import threading

import pytest

from notimux.state import JsonState, StateError


def test_commit_persists_atomically(tmp_path):
    path = tmp_path / "notimux-state.json"
    state = JsonState(path)
    state.load()
    state.commit("strm_a", set_cursor=True, cursor="c1")
    state.commit("strm_a", receipt="evt_1")

    on_disk = json.loads(path.read_text())
    entry = on_disk["streams"]["strm_a"]
    assert entry["cursor"] == "c1"
    assert entry["recent_event_ids"] == ["evt_1"]
    assert entry["last_error"] is None
    assert not path.with_name(path.name + ".tmp").exists()


def test_cursor_resume_is_exact(tmp_path):
    path = tmp_path / "notimux-state.json"
    state = JsonState(path)
    state.load()
    state.commit("strm_a", set_cursor=True, cursor="c9")
    del state

    revived = JsonState(path)
    revived.load()
    assert revived.stream_state("strm_a")["cursor"] == "c9"


def test_receipt_history_is_capped_and_deduplicated(tmp_path):
    state = JsonState(tmp_path / "s.json", event_cap=4)
    state.load()
    for n in range(6):
        state.commit("strm_a", receipt=f"evt_{n}")
    state.commit("strm_a", receipt="evt_5")

    receipts = state.stream_state("strm_a")["recent_event_ids"]
    assert receipts == ["evt_2", "evt_3", "evt_4", "evt_5"]


def test_malformed_state_is_reported_not_destroyed(tmp_path):
    path = tmp_path / "notimux-state.json"
    path.write_text("{ this is not json", encoding="utf-8")

    state = JsonState(path)
    with pytest.raises(StateError):
        state.load()
    assert path.read_text() == "{ this is not json"


def test_malformed_entries_are_rejected(tmp_path):
    path = tmp_path / "notimux-state.json"
    path.write_text(
        json.dumps({"streams": {"strm_a": {"cursor": 17}}}), encoding="utf-8"
    )
    state = JsonState(path)
    with pytest.raises(StateError):
        state.load()


def test_error_recording_is_bounded_and_clearable(tmp_path):
    state = JsonState(tmp_path / "s.json")
    state.load()
    state.commit("strm_a", error="x" * 2000)
    assert len(state.stream_state("strm_a")["last_error"]) == 500
    state.commit("strm_a", clear_error=True)
    assert state.stream_state("strm_a")["last_error"] is None


def test_concurrent_commits_are_serialized(tmp_path):
    state = JsonState(tmp_path / "s.json", event_cap=64)
    state.load()

    def hammer(offset: int) -> None:
        for n in range(200):
            state.commit("strm_a", receipt=f"evt_{offset}_{n}")

    threads = [threading.Thread(target=hammer, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    receipts = state.stream_state("strm_a")["recent_event_ids"]
    assert len(receipts) == 64
    assert len(set(receipts)) == 64
    assert json.loads((tmp_path / "s.json").read_text())["streams"]["strm_a"]


def test_in_memory_mode_writes_nothing(tmp_path):
    state = JsonState(None)
    state.load()
    state.commit("strm_a", set_cursor=True, cursor="c1")
    assert state.stream_state("strm_a")["cursor"] == "c1"
    assert list(tmp_path.iterdir()) == []
