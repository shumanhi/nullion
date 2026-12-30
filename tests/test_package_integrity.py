from __future__ import annotations

import importlib
import os
import pathlib
import tomllib

import pytest


ROOT = pathlib.Path(
    os.environ.get(
        "NULLION_APP_REPO",
        pathlib.Path(__file__).resolve().parents[1],
    )
).resolve()


def test_auth_runtime_dependencies_are_declared() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = "\n".join(pyproject["project"]["dependencies"])

    assert "httpx" in dependencies


def test_pdf_runtime_dependencies_are_declared() -> None:
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = "\n".join(pyproject["project"]["dependencies"])

    assert "pillow" in dependencies
    assert "pypdf" in dependencies


def test_capability_dependency_catalog_is_installed_with_runtime() -> None:
    from nullion.capability_dependencies import list_capability_dependencies

    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = "\n".join(item.lower() for item in pyproject["project"]["dependencies"])

    for dependency in list_capability_dependencies():
        package = dependency.package.lower()
        assert package in dependencies or package.replace("_", "-") in dependencies


def test_an_extra_install_keeps_the_versions_that_nullion_ships() -> None:
    from packaging.requirements import Requirement
    from packaging.utils import canonicalize_name

    from nullion.capability_dependencies import list_capability_dependencies

    shipped = _locked_for({})
    for dependency in list_capability_dependencies():
        wanted = Requirement(dependency.requirement)
        assert wanted.specifier.contains(shipped[canonicalize_name(wanted.name)]), wanted


def _locked_for(system: dict[str, str]) -> dict[str, str]:
    from packaging.requirements import Requirement
    from packaging.utils import canonicalize_name

    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    locked = {}
    for line in map(Requirement, pyproject["project"]["dependencies"]):
        (exact,) = line.specifier
        assert exact.operator == "==" and "*" not in exact.version, line
        if line.marker is None or line.marker.evaluate({**system, "extra": ""}):
            assert canonicalize_name(line.name) not in locked, line
            locked[canonicalize_name(line.name)] = exact.version
    return locked


@pytest.mark.parametrize("python", ["3.11.2", "3.11.9", "3.12.8", "3.13.5"])
@pytest.mark.parametrize("platform, machine", [
    ("darwin", "arm64"), ("darwin", "x86_64"), ("linux", "x86_64"), ("linux", "aarch64"), ("win32", "AMD64")])
def test_every_library_has_one_exact_version_on_every_system(python, platform, machine) -> None:
    from packaging.requirements import Requirement
    from packaging.utils import canonicalize_name

    system = {"python_full_version": python, "python_version": python.rpartition(".")[0], "sys_platform": platform,
              "platform_machine": machine, "implementation_name": "cpython", "platform_python_implementation": "CPython"}
    locked = _locked_for(system)
    for line in (ROOT / "requirements.in").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            wanted = Requirement(line)
            if wanted.marker is None or wanted.marker.evaluate({**system, "extra": ""}):
                assert wanted.specifier.contains(locked[canonicalize_name(wanted.name)]), (
                    f"Run scripts/lock_libraries.py: {line}")


@pytest.mark.skipif(os.environ.get("NULLION_E2E_CONTAINER") != "1", reason="Only the test container must match")
def test_the_tests_run_with_the_locked_versions() -> None:
    from importlib.metadata import version

    locked = _locked_for({})
    assert {name: version(name) for name in locked} == locked


def test_installed_entrypoint_modules_import() -> None:
    for module_name in ("nullion.auth", "nullion.secure_storage"):
        importlib.import_module(module_name)
