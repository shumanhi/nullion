from __future__ import annotations

import os
from pathlib import Path
from types import SimpleNamespace

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_RUN_E2E") != "1",
    reason="set NULLION_RUN_E2E=1 to run Builder capability dependency delivery e2e tests",
)


def test_builder_dependency_proposal_can_be_reviewed_and_accepted_from_web_api(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from fastapi.testclient import TestClient
    from nullion import builder_capabilities
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    def fake_install(dependency_id: str) -> dict[str, object]:
        return {
            "dependency_id": dependency_id,
            "package": dependency_id,
            "requirement": f"{dependency_id}>=0",
            "command": ["python", "-m", "pip", "install", dependency_id],
            "returncode": 0,
            "stdout": "",
            "stderr": "",
            "installed": True,
            "installed_version": "9.9.9",
        }

    def fake_install_dependency(dependency) -> dict[str, object]:
        return {
            "dependency_id": dependency.dependency_id,
            "package": dependency.package,
            "requirement": dependency.requirement,
            "command": ["python", "-m", "pip", "install", dependency.requirement],
            "returncode": 0,
            "stdout": "",
            "stderr": "",
            "installed": True,
            "installed_version": "8.8.8",
        }

    real_status = builder_capabilities.capability_dependency_status

    def fake_dependency_status(dependency):
        if dependency.package == "pandas":
            return SimpleNamespace(dependency=dependency, installed=True, installed_version="8.8.8")
        return real_status(dependency)

    monkeypatch.setattr(builder_capabilities, "install_capability_dependency", fake_install)
    monkeypatch.setattr(builder_capabilities, "install_dependency", fake_install_dependency)
    monkeypatch.setattr(builder_capabilities, "capability_dependency_status", fake_dependency_status)

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    app = create_app(runtime, orchestrator=None, registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))

    with TestClient(app) as client:
        proposed = client.post("/api/capabilities/dependencies/soundfile/propose")
        assert proposed.status_code == 200
        proposal = proposed.json()["proposal"]
        assert proposal["approval_mode"] == "dependency"
        assert "create or update files/artifacts" in proposal["acceptance_benefit"]

        status = client.get("/api/status?full=1").json()
        pending = [
            item
            for item in status["builder_proposals"]
            if item["proposal_id"] == proposal["proposal_id"]
        ]
        assert pending
        assert pending[0]["approval_mode"] == "dependency"
        assert pending[0]["acceptance_benefit"] == proposal["acceptance_benefit"]
        with builder_capabilities.proposal_resolution(runtime, proposal["proposal_id"]):
            conflict = client.post(f"/api/builder/proposals/{proposal['proposal_id']}/reject")
            assert conflict.status_code == 409
            assert conflict.json()["ok"] is False
        assert "dependency:soundfile" in pending[0]["suggested_tags"]
        assert status["health"]["attention_needed"] >= 1

        accepted = client.post(f"/api/builder/proposals/{proposal['proposal_id']}/accept")
        assert accepted.status_code == 200
        assert accepted.json()["type"] == "dependency"
        assert accepted.json()["result"]["installed_version"] == "9.9.9"

        refreshed = client.get("/api/status?full=1").json()
        accepted_records = [
            item
            for item in refreshed["builder_proposals"]
            if item["proposal_id"] == proposal["proposal_id"]
        ]
        assert accepted_records[0]["status"] == "accepted"

        custom = client.post(
            "/api/capabilities/custom-dependency/propose",
            json={
                "package": "pandas",
                "import_name": "pandas",
                "license": "BSD-3-Clause",
                "github_url": "https://github.com/pandas-dev/pandas",
                "git_ref": "v2.2.0",
                "docs_url": "https://pandas.pydata.org/docs/",
                "summary": "Use for dataframe analysis when a local Python workflow needs it.",
            },
        )
        assert custom.status_code == 200
        custom_proposal = custom.json()["proposal"]
        custom_status = client.get("/api/status?full=1").json()
        custom_pending = [
            item
            for item in custom_status["builder_proposals"]
            if item["proposal_id"] == custom_proposal["proposal_id"]
        ]
        assert custom_pending
        assert custom_pending[0]["approval_mode"] == "dependency"
        assert "custom_dependency" in custom_pending[0]["suggested_tags"]
        assert "package:pandas" in custom_pending[0]["suggested_tags"]
        assert any("git+https://github.com/pandas-dev/pandas.git@v2.2.0" in step for step in custom_pending[0]["suggested_steps"])

        custom_accepted = client.post(f"/api/builder/proposals/{custom_proposal['proposal_id']}/accept")
        assert custom_accepted.status_code == 200
        assert custom_accepted.json()["type"] == "dependency"
        assert custom_accepted.json()["result"]["package"] == "pandas"
        assert custom_accepted.json()["result"]["installed_version"] == "8.8.8"

        from nullion.builder_capabilities import format_installed_dependency_context

        context = format_installed_dependency_context(runtime)
        assert context is not None
        assert "pandas" in context
        assert "import `pandas`" in context
        assert "dataframe analysis" in context
