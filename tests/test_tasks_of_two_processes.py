"""Two processes share one database. A save by the one with the older state must not undo the other's tasks."""
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from nullion.runtime import bootstrap_persistent_runtime
from nullion.task_frames import (TaskFrame, TaskFrameExecutionContract, TaskFrameFinishCriteria, TaskFrameOperation,
                                 TaskFrameOutputContract, TaskFrameStatus)

START = datetime(2026, 12, 28, 12, tzinfo=UTC)


def frame(identity, chat="web:1", status=TaskFrameStatus.RUNNING, minutes=0):
    at = START + timedelta(minutes=minutes)
    return TaskFrame(identity, chat, "branch", "turn", None, status, TaskFrameOperation.ANSWER_WITH_CONTEXT, None,
                     TaskFrameExecutionContract(), TaskFrameOutputContract(), TaskFrameFinishCriteria(), identity, START, at)


@pytest.fixture
def two(tmp_path):
    path = tmp_path / "runtime.db"
    old = bootstrap_persistent_runtime(path)
    old.store.add_task_frame(frame("shared"))
    old.store.set_active_task_frame_id("web:1", "shared")
    old.checkpoint(force=True)
    return old, bootstrap_persistent_runtime(path), path


def save_older(old):
    old.store.add_conversation_ingress_id("telegram:42", "message")  # Without a change of its own nothing is saved.
    old.checkpoint()


def saved(path):
    store = bootstrap_persistent_runtime(path).store
    return store.task_frames, store.active_task_frames


def test_new_tasks_of_the_other_process_stay(two):
    old, other, path = two
    other.store.add_task_frame(frame("new", "web:2", minutes=1))
    other.store.set_active_task_frame_id("web:2", "new")
    other.checkpoint(force=True)
    save_older(old)
    frames, active = saved(path)
    assert set(frames) == {"shared", "new"} and active == {"web:1": "shared", "web:2": "new"}


def test_a_finished_task_is_not_opened_again(two):
    old, other, path = two
    other.store.add_task_frame(frame("shared", status=TaskFrameStatus.COMPLETED, minutes=1))
    other.store.set_active_task_frame_id("web:1", None)
    other.checkpoint(force=True)
    save_older(old)
    frames, active = saved(path)
    assert frames["shared"].status is TaskFrameStatus.COMPLETED and not active


def test_the_chat_keeps_pointing_to_the_newer_task(two):
    old, other, path = two
    other.store.add_task_frame(frame("new", minutes=1))
    other.store.set_active_task_frame_id("web:1", "new")
    other.checkpoint(force=True)
    save_older(old)
    assert saved(path)[1] == {"web:1": "new"}


def test_a_task_that_the_other_process_removed_does_not_come_back(two):
    old, other, path = two
    other.store.remove_task_frame("shared")
    other.checkpoint(force=True)
    save_older(old)
    assert saved(path) == ({}, {})


def test_own_changes_are_still_saved(two):
    old, other, path = two
    other.store.add_task_frame(frame("new", "web:2", minutes=1))
    other.checkpoint(force=True)
    old.store.add_task_frame(replace(old.store.task_frames["shared"], status=TaskFrameStatus.COMPLETED,
                                     updated_at=START + timedelta(minutes=2)))
    old.store.set_active_task_frame_id("web:1", None)
    old.checkpoint()
    frames, active = saved(path)
    assert set(frames) == {"shared", "new"} and frames["shared"].status is TaskFrameStatus.COMPLETED and not active


def test_an_own_removal_is_still_saved(two):
    old, other, path = two
    other.store.add_task_frame(frame("new", "web:2", minutes=1))
    other.checkpoint(force=True)
    old.store.remove_task_frame("shared")
    old.checkpoint()
    frames, active = saved(path)
    assert set(frames) == {"new"} and not active


def test_a_second_save_keeps_the_tasks_too(two):
    old, other, path = two
    other.store.add_task_frame(frame("new", "web:2", minutes=1))
    other.store.set_active_task_frame_id("web:2", "new")
    other.checkpoint(force=True)
    save_older(old)
    old.store.add_conversation_ingress_id("telegram:42", "next message")
    old.checkpoint(force=True)
    frames, active = saved(path)
    assert set(frames) == set(old.store.task_frames) == {"shared", "new"}
    assert active == old.store.active_task_frames == {"web:1": "shared", "web:2": "new"}


def test_a_task_closed_after_a_small_save_stays_closed(tmp_path):
    """The small save after each message writes the current task, so the next full save has to know about it."""
    path = tmp_path / "runtime.db"
    old = bootstrap_persistent_runtime(path)
    old.checkpoint(force=True)
    turn = old.process_conversation_message(conversation_id="web:1", chat_id="1", user_message="hello").turn
    old.store.add_task_frame(replace(frame("own"), source_turn_id=turn.turn_id))
    old.store.set_active_task_frame_id("web:1", "own")
    old.checkpoint_conversation_events(conversation_id="web:1")
    assert saved(path)[1] == {"web:1": "own"}
    other = bootstrap_persistent_runtime(path)
    other.store.add_task_frame(frame("new", "web:2", minutes=1))
    other.checkpoint(force=True)
    old.store.set_active_task_frame_id("web:1", None)
    old.checkpoint()
    frames, active = saved(path)
    assert set(frames) == {"own", "new"} and not active


def test_a_removed_task_makes_room_for_the_new_one(two):
    old, other, path = two
    other.store.remove_task_frame("shared")
    other.store.add_task_frame(frame("new", minutes=1))
    other.store.set_active_task_frame_id("web:1", "new")
    other.checkpoint(force=True)
    save_older(old)
    frames, active = saved(path)
    assert set(frames) == {"new"} and active == old.store.active_task_frames == {"web:1": "new"}


def test_a_task_stopped_in_the_web_chat_stays_stopped_after_a_partial_reload(two):
    """The web process reloads only some kinds of records for its dashboard. That has to note the tasks as well."""
    from nullion.runtime_persistence import _load_runtime_store_sqlite_collections
    from nullion.web_app import _cancel_web_task_frame

    web, _, path = two
    web.store = _load_runtime_store_sqlite_collections(path, ("task_frames", "active_task_frames"))
    web.last_checkpoint_fingerprint = web.last_checkpoint_file_signature = None
    _cancel_web_task_frame(web, frame_id="shared", reason="test", source_label="web")
    frames, active = saved(path)
    assert frames["shared"].status is TaskFrameStatus.CANCELLED
    assert not active and not web.store.active_task_frames
