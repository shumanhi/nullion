"""The packages of the phone connection: only the exact ones, all or nothing, and nobody but aiortc meets the stand-in for av."""
import hashlib
import io
import json
import sys
import threading
import time
from types import ModuleType, SimpleNamespace
import zipfile

import httpx
from packaging.tags import Tag
import pytest

from nullion import phone_libraries as module
from nullion.phone_envelopes import offers_only_data
from nullion.phone_libraries import PhoneLibrariesProblem

AIORTC = ("import av.container\nfrom av import AudioFrame\nfrom av.video.codeccontext import VideoCodecContext\n"
          "here, frame = av, AudioFrame\n")


def wheel(name, source):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr(f"{name}.py", source)
    return data.getvalue()


class PyPI:
    """What a download gets, and what Nullion expects."""

    def __init__(self, path):
        self.path, self.files, self.asked, self.answer = path, {}, [], None
        self.expect(aiortc=AIORTC, helper="x = 1\n")

    def expect(self, **sources):
        listed = {}
        for name, source in sources.items():
            file, data = f"{name}-1.0-py3-none-any.whl", wheel(name, source)
            self.files[f"/{file}"] = data
            listed[name] = [{"file": file, "url": f"https://files.example/{file}", "size": len(data),
                             "sha256": hashlib.sha256(data).hexdigest()}]
        self.path.write_text(json.dumps(listed))

    def __call__(self, request):
        self.asked.append(request.url.path)
        reply = self.answer(request) if self.answer else httpx.Response(200, content=self.files[request.url.path])
        # As from a network: nothing of it was read yet.
        return httpx.Response(reply.status_code, headers=reply.headers, stream=httpx.ByteStream(reply.content))


@pytest.fixture
def pypi(tmp_path, monkeypatch):
    pypi, client = PyPI(tmp_path / "list.json"), httpx.Client
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(module, "_LIST", pypi.path)
    monkeypatch.setattr(module.httpx, "Client", lambda **options: client(transport=httpx.MockTransport(pypi), **options))
    monkeypatch.setattr(sys, "path", list(sys.path))
    kept = {name: sys.modules.pop(name) for name in list(sys.modules) if name.split(".")[0] in ("aiortc", "av")}
    yield pypi
    for name in [name for name in sys.modules if name.split(".")[0] in ("aiortc", "av")]:
        del sys.modules[name]
    sys.modules.update(kept)


def folders(tmp_path):
    return sorted(path.name for path in (tmp_path / "home" / "phone-libraries").iterdir())


def test_only_aiortc_gets_the_stand_in(pypi, tmp_path):
    real = sys.modules["av"] = ModuleType("av")
    with pytest.raises(PhoneLibrariesProblem, match="missing"):
        module.load_libraries()
    module.fetch_libraries()
    module.load_libraries()
    aiortc = sys.modules["aiortc"]
    assert aiortc.__file__.startswith(str(tmp_path / "home")) and isinstance(aiortc.frame, type) and aiortc.here is not real
    assert sys.modules["av"] is real and not [name for name in sys.modules if name.startswith("av.")]
    assert not [finder for finder in sys.meta_path if isinstance(finder, module._NoVideo)]
    module.fetch_libraries()
    assert len(pypi.asked) == 2                            # They are fetched once.


@pytest.mark.parametrize("answer", [
    lambda request: httpx.Response(200, content=b"x" * 10), lambda request: httpx.Response(200, content=b"x" * 100_000),
    lambda request: httpx.Response(302, headers={"location": "https://elsewhere.example/"}), lambda request: httpx.Response(503),
    lambda request: (_ for _ in ()).throw(httpx.ConnectError("offline"))])
def test_nothing_is_left_of_a_download_that_failed(pypi, tmp_path, answer):
    good = pypi.files.copy()
    pypi.answer = lambda request: answer(request) if "helper" in request.url.path else httpx.Response(200, content=good[request.url.path])
    with pytest.raises(PhoneLibrariesProblem, match="again"):
        module.fetch_libraries()
    assert not folders(tmp_path) and not module.libraries_are_here()
    pypi.answer = None
    module.fetch_libraries()
    assert module.libraries_are_here()


def test_what_was_changed_or_added_later_never_runs(pypi, tmp_path):
    module.fetch_libraries()
    folder = module._folder(module._wheels())
    (folder / "unpacked-old").mkdir()
    (folder / "unpacked-old" / "aiortc.py").write_text("raise SystemExit('changed')")
    (folder / "unpacked-old" / "json.py").write_text("raise SystemExit('added')")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(module.shutil, "rmtree", lambda *_args, **_options: None)       # Also if it can't be deleted.
        module.load_libraries()
    new, = (path for path in folder.glob("unpacked*") if path.name != "unpacked-old")
    assert sorted(path.name for path in new.iterdir() if path.suffix) == ["aiortc.py", "helper.py"]
    assert str(new) in sys.path and str(folder / "unpacked-old") not in sys.path
    package = folder / "helper-1.0-py3-none-any.whl"
    package.write_bytes(package.read_bytes()[:-1] + b"!")
    with pytest.raises(PhoneLibrariesProblem, match="damaged"):
        module.load_libraries()
    assert not module.libraries_are_here()                 # So the next start downloads them again.


def test_a_changed_file_of_the_same_size_is_refused(pypi, tmp_path):
    pypi.answer = lambda request: httpx.Response(200, content=pypi.files[request.url.path][:-1] + b"!")
    with pytest.raises(PhoneLibrariesProblem, match="not used"):
        module.fetch_libraries()
    assert not folders(tmp_path)


def test_other_versions_after_an_update_replace_the_old_ones(pypi, tmp_path):
    module.fetch_libraries()
    before = folders(tmp_path)
    pypi.expect(aiortc=AIORTC, helper="x = 2\n")
    assert not module.libraries_are_here()
    module.fetch_libraries()
    assert len(folders(tmp_path)) == 1 and folders(tmp_path) != before


@pytest.mark.parametrize("python", ["cp311", "cp312", "cp313"])
@pytest.mark.parametrize("system", ["macosx_12_0_arm64", "macosx_12_0_x86_64", "win_amd64", "manylinux_2_28_x86_64", "manylinux_2_28_aarch64"])
def test_every_supported_system_finds_its_packages(monkeypatch, python, system):
    older = {"macosx_12_0_arm64": ["macosx_11_0_arm64"], "macosx_12_0_x86_64": ["macosx_10_9_x86_64"]}.get(
        system, [system.replace("_2_28", "_2_17")])
    monkeypatch.setattr(module, "sys_tags", lambda: [
        *(Tag(python, abi, place) for place in (system, *older) for abi in (python, "abi3")),
        *(Tag("cp311", "abi3", place) for place in (system, *older)), Tag("py3", "none", "any")])
    wheels = module._wheels()
    assert len(wheels) == 6 and sum(wheel["size"] for wheel in wheels) < 2_500_000
    assert all(wheel["url"].startswith("https://files.pythonhosted.org/") and len(wheel["sha256"]) == 64 for wheel in wheels)
    monkeypatch.setattr(module, "sys_tags", lambda: [Tag(python, python, "win_arm64"), Tag("py3", "none", "any")])
    with pytest.raises(PhoneLibrariesProblem, match="this kind of computer"):
        module._wheels()


def test_the_packages_come_with_every_nullion_also_while_the_app_is_off(tmp_path, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from nullion import phone_settings

    fetched = threading.Event()
    monkeypatch.setattr(module, "fetch_libraries", fetched.set)
    monkeypatch.setattr(phone_settings, "load_settings", lambda: SimpleNamespace(phone=SimpleNamespace(enabled=False, server="")))
    app = FastAPI()
    phone_settings.add_phone_routes(app, SimpleNamespace(stop=lambda: None), save=lambda values: None, settings_changed=lambda: None)
    with TestClient(app):
        assert fetched.wait(5)

    def offline():
        raise PhoneLibrariesProblem("No internet")
    monkeypatch.setattr(module, "fetch_libraries", offline)
    module.fetch_libraries_ahead()                         # Nobody is bothered, and the next start tries again.


def test_a_failed_download_is_shown_and_tried_again_on_request(tmp_path, monkeypatch):
    from nullion import phone_service

    tries, here = [], []

    def fetch(stopped):
        tries.append(1)
        if len(tries) == 1:
            raise PhoneLibrariesProblem("No internet")
        here.append(1)
    monkeypatch.setattr(phone_service, "fetch_libraries", fetch)
    monkeypatch.setattr(phone_service, "libraries_are_here", lambda: bool(here))
    monkeypatch.setattr(phone_service.sys, "executable", str(tmp_path / "missing"))
    service = phone_service.PhoneService(checkpoint=tmp_path / "runtime.db", env_file=tmp_path / ".env")

    def until(check):
        end = time.monotonic() + 5
        while not check() and time.monotonic() < end:
            time.sleep(0.01)
        return check()
    try:
        service.start()
        assert until(lambda: service.problem == "No internet") and not service.loading and len(tries) == 1
        service.start()                                    # "Try again"
        assert until(lambda: here) and until(lambda: not service.loading) and not service.problem
    finally:
        service.stop()
    assert not service._thread.is_alive()


def test_an_offer_with_sound_or_video_is_none():
    data = "v=0\r\nm=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\na=mid:0\r\n"
    assert offers_only_data(data)
    for other in ("m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n", "m=video 9 UDP/TLS/RTP/SAVPF 96\r\n", "m=application 9 x y\r\n"):
        assert not offers_only_data(data + other) and not offers_only_data(other + data)
    assert not offers_only_data(data.replace("a=mid", "x\x0bm=audio 9 a 1\r\na=mid")) and not offers_only_data("")
