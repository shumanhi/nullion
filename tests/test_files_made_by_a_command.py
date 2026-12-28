"""Which files a terminal command made or changed."""

from __future__ import annotations

import os

import pytest

from nullion.agent_turn import artifacts


@pytest.fixture
def folder(tmp_path, monkeypatch):
    root = tmp_path / "artifacts"
    (root / "older").mkdir(parents=True)
    monkeypatch.setattr(artifacts, "_artifact_roots_for_agent_turn", lambda store, principal: (root,))
    return root


def changed(before):
    return artifacts._new_artifact_paths_since(before, runtime_store=None, principal_id="someone")


def test_only_new_and_changed_files_that_can_be_delivered_are_found(folder):
    (folder / "older" / "kept.txt").write_text("kept")
    (folder / "older" / "grown.txt").write_text("old")
    before = artifacts._artifact_root_snapshot(None, principal_id="someone")
    assert changed(before) == []
    (folder / "older" / "grown.txt").write_text("old and new")
    (folder / "older" / "new.csv").write_text("a,b")
    (folder / "empty.txt").write_text("")
    os.symlink(folder / "nowhere.txt", folder / "broken.txt")
    assert {os.path.basename(path) for path in changed(before)} == {"grown.txt", "new.csv"}


def test_a_new_link_to_an_old_file_makes_no_new_file(folder):
    (folder / "old.txt").write_text("last week")
    before = artifacts._artifact_root_snapshot(None, principal_id="someone")
    os.symlink(folder / "old.txt", folder / "latest.txt")
    assert changed(before) == []
    (folder / "old.txt").write_text("last week and today")
    assert [os.path.basename(path) for path in changed(before)] == ["old.txt"]


def test_looking_before_a_command_opens_no_file(folder, monkeypatch):
    for number in range(50):
        (folder / f"{number}.html").write_text("<!doctype html><html><body><p>Report</p></body></html>")

    def described(path, *, artifact_root):
        raise AssertionError("Every command would wait for this")

    monkeypatch.setattr("nullion.artifacts.artifact_descriptor_for_path", described)
    before = artifacts._artifact_root_snapshot(None, principal_id="someone")
    assert len(before) == 50 and changed(before) == []
