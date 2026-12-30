"""Native webview shell for the local Nullion Web UI."""
from __future__ import annotations

import argparse
import atexit
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from urllib.parse import quote
from urllib.parse import urljoin
from urllib.parse import urlsplit
from urllib.parse import urlunsplit
from urllib.error import HTTPError
from urllib.error import URLError
from urllib.request import Request
from urllib.request import urlopen
import webbrowser

from nullion.app_launcher import icon_image
from nullion.entrypoint_guard import run_user_facing_entrypoint, single_instance
from nullion.http_transport import close_http_error_response
from nullion.tray_app import _DEFAULT_HOST, _DEFAULT_PORT, _load_env as _load_tray_env, _web_base_url
from nullion.version import version_tag
from nullion.web_theme import page_background
from nullion.window_state import WindowState


_DEFAULT_NULLION_HOME = Path.home() / ".nullion"
_CHECKS_BEFORE_START = 3  # A restart leaves the web app unreachable for a moment, too.
_BROWSER_WAIT_SECONDS = 60


def _configured_nullion_home() -> Path:
    configured = os.environ.get("NULLION_HOME")
    if configured and configured.strip():
        return Path(configured).expanduser()
    return _DEFAULT_NULLION_HOME.expanduser()


class _DynamicNullionHome(os.PathLike[str]):
    def __fspath__(self) -> str:
        return str(_configured_nullion_home())

    def __str__(self) -> str:
        return str(Path(self))

    def __getattr__(self, name: str):
        return getattr(Path(self), name)

    def __truediv__(self, key: str) -> Path:
        return Path(self) / key

    def __eq__(self, other: object) -> bool:
        try:
            return Path(self) == Path(other)  # type: ignore[arg-type]
        except TypeError:
            return False

    def __repr__(self) -> str:
        return repr(Path(self))


class _DynamicWebviewPidFile(os.PathLike[str]):
    def __fspath__(self) -> str:
        return str(_configured_nullion_home() / "webview.pid")

    def __str__(self) -> str:
        return str(Path(self))

    def __getattr__(self, name: str):
        return getattr(Path(self), name)

    def __eq__(self, other: object) -> bool:
        try:
            return Path(self) == Path(other)  # type: ignore[arg-type]
        except TypeError:
            return False

    def __repr__(self) -> str:
        return repr(Path(self))


_NULLION_HOME = _DynamicNullionHome()
_WEBVIEW_PID_FILE: os.PathLike[str] | Path | None = _DynamicWebviewPidFile()


def _env_web_host() -> str:
    return os.environ.get("NULLION_WEB_HOST", _DEFAULT_HOST)


def _env_web_port() -> int:
    try:
        return int(os.environ.get("NULLION_WEB_PORT", _DEFAULT_PORT))
    except (TypeError, ValueError):
        return _DEFAULT_PORT


def _resolve_target_args(args) -> None:
    if args.host is None:
        args.host = _env_web_host()
    if args.port is None:
        args.port = _env_web_port()


def _nullion_home() -> Path:
    return _configured_nullion_home()


def _webview_pid_file() -> Path:
    if _WEBVIEW_PID_FILE is not None:
        return Path(_WEBVIEW_PID_FILE).expanduser()
    return _nullion_home() / "webview.pid"


def _load_env(env_file: str | None) -> None:
    _load_tray_env(env_file, override=bool(env_file) or bool(os.environ.get("NULLION_HOME")))


def _pid_is_running(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _focus_process(pid: int) -> bool:
    """Bring the window of this process to the front. Returns whether there is one."""
    if os.name == "nt":
        return _focus_windows_window(pid)
    if not _pid_is_running(pid):
        return False
    try:
        if sys.platform == "darwin":
            import AppKit

            running = AppKit.NSRunningApplication.runningApplicationWithProcessIdentifier_(pid)
            if running is not None:
                running.activateWithOptions_(AppKit.NSApplicationActivateAllWindows
                                             | AppKit.NSApplicationActivateIgnoringOtherApps)
    except Exception:
        pass  # The window is open, only not in front.
    return True


def _focus_windows_window(pid: int) -> bool:
    import ctypes
    from ctypes import wintypes

    user32, found = ctypes.WinDLL("user32"), []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def visit(window, _parameter):
        owner = wintypes.DWORD()
        user32.GetWindowThreadProcessId(window, ctypes.byref(owner))
        if owner.value != pid or not user32.IsWindowVisible(window):
            return True
        found.append(window)
        if user32.IsIconic(window):
            user32.ShowWindow(window, 9)  # SW_RESTORE
        user32.SetForegroundWindow(window)
        return False

    user32.EnumWindows(visit, 0)
    return bool(found)


def _open_window_pid() -> int:
    try:
        return int(_webview_pid_file().read_text().strip())
    except (OSError, ValueError):
        return 0


def _write_window_pid() -> None:
    """Name the open window for a second start and for a reload. Only the holder of the window lock calls this."""
    pid_file = _webview_pid_file()
    pid_file.parent.mkdir(parents=True, exist_ok=True)
    pid_file.write_text(f"{os.getpid()}\n")

    def cleanup() -> None:
        try:
            if pid_file.read_text().strip() == str(os.getpid()):
                pid_file.unlink()
        except Exception:
            pass

    atexit.register(cleanup)


def _webview_icon_path(home: Path | None = None) -> str:
    icon_dir = (home or _nullion_home()) / "icons"
    icon_dir.mkdir(parents=True, exist_ok=True)
    image = icon_image(512, margin=sys.platform == "darwin")
    if os.name == "nt":
        path = icon_dir / "nullion-robot.ico"
        image.save(path, format="ICO", sizes=[(16, 16), (24, 24), (32, 32), (48, 48), (64, 64)])
    else:
        path = icon_dir / "nullion-robot.png"
        image.save(path, format="PNG")
    return str(path)


def _set_macos_app_icon(icon_path: str) -> None:
    if sys.platform != "darwin":
        return
    try:
        import AppKit

        if AppKit.NSBundle.mainBundle().bundleIdentifier() == "ai.nullion.desktop":
            return  # The Nullion app brings its icon.
        image = AppKit.NSImage.alloc().initWithContentsOfFile_(icon_path)
        if image is not None:
            AppKit.NSApplication.sharedApplication().setApplicationIconImage_(image)
    except Exception:
        pass


def _resolve_window_size(webview_module) -> tuple[int, int]:
    """Pick a sensible default window size that fits the user's display.

    Resolution order:
      1. Explicit env vars NULLION_WEBVIEW_WIDTH / NULLION_WEBVIEW_HEIGHT.
      2. 1240x820, or the size of the primary screen if that is smaller.
      3. The same size if pywebview can't tell us the screen size.
    """
    # Explicit override wins.
    try:
        env_w = int(os.environ.get("NULLION_WEBVIEW_WIDTH", "") or 0)
        env_h = int(os.environ.get("NULLION_WEBVIEW_HEIGHT", "") or 0)
    except ValueError:
        env_w = env_h = 0
    if env_w > 0 and env_h > 0:
        return env_w, env_h

    fallback = (1240, 820)
    try:
        screens = list(webview_module.screens or [])
    except Exception:
        screens = []
    if not screens:
        return fallback

    # Use the primary (first) screen's dimensions.
    s = screens[0]
    sw = int(getattr(s, "width", 0) or 0)
    sh = int(getattr(s, "height", 0) or 0)
    if sw <= 0 or sh <= 0:
        return fallback

    return min(fallback[0], sw), min(fallback[1], sh)


def _last_bounds(webview_module, state: WindowState) -> tuple[int, int, int, int] | None:
    try:
        return state.bounds(list(webview_module.screens or []))
    except Exception:
        return None


def _avatar_data_url() -> str:
    path = Path(__file__).resolve().parent / "assets" / "nullion-assistant-avatar.svg"
    try:
        svg = path.read_text(encoding="utf-8")
    except OSError:
        return ""
    return f"data:image/svg+xml;charset=utf-8,{quote(svg)}"


def _webview_version_tag() -> str:
    try:
        return str(version_tag() or "").strip()
    except Exception:
        return ""


def _restart_all_services_for_loading_screen() -> dict[str, object]:
    try:
        from nullion.service_control import restart_managed_services

        results = restart_managed_services(continue_on_error=True)
        payload = [
            {"service": result.service, "ok": result.ok, "message": result.message}
            for result in results
        ]
        ok_count = sum(1 for result in results if result.ok and result.service != "browser")
        if ok_count:
            return {
                "ok": True,
                "message": f"Restart requested for {ok_count} installed service{'s' if ok_count != 1 else ''}.",
                "results": payload,
            }
        if payload:
            return {
                "ok": False,
                "message": "No installed Nullion services could be restarted.",
                "results": payload,
            }
    except Exception as exc:
        service_error = str(exc)
    else:
        service_error = "No installed Nullion services were found."

    try:
        subprocess.Popen(["nullion", "--restart"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception as exc:
        return {
            "ok": False,
            "message": f"Restart failed: {service_error}; fallback command failed: {exc}",
            "results": [],
        }
    return {
        "ok": True,
        "message": "Restart command launched.",
        "results": [{"service": "nullion", "ok": True, "message": "Ran nullion --restart."}],
    }


def _check_loading_screen_health(base_url: str) -> dict[str, object]:
    health_url = urljoin(base_url, "/api/health")
    request = Request(health_url, headers={"User-Agent": "NullionWebview/health"})
    try:
        with urlopen(request, timeout=2) as response:
            status = getattr(response, "status", 200)
            return {
                "ok": 200 <= int(status) < 300,
                "status": int(status),
                "message": "Local app is healthy.",
            }
    except HTTPError as exc:
        close_http_error_response(exc)
        return {
            "ok": False,
            "status": int(exc.code),
            "message": f"Health check returned HTTP {exc.code}.",
        }
    except (TimeoutError, URLError, OSError) as exc:
        reason = getattr(exc, "reason", None) or str(exc)
        return {
            "ok": False,
            "status": 0,
            "message": f"Cannot reach the local app: {reason}",
        }


def _start_nullion(url: str) -> bool:
    """Start Nullion if it doesn't run. Returns whether it is starting."""
    try:
        from nullion.service_control import start_stopped_services

        return start_stopped_services(port=urlsplit(url).port or _DEFAULT_PORT)
    except Exception as exc:
        print(f"nullion-webview: Nullion could not be started: {exc}", file=sys.stderr)
        return False


def _open_in_browser(url: str) -> None:
    """For a computer that can't show the window, for example a Linux without a web view."""
    if not _check_loading_screen_health(url)["ok"] and _start_nullion(url):
        deadline = time.monotonic() + _BROWSER_WAIT_SECONDS
        while time.monotonic() < deadline and not _check_loading_screen_health(url)["ok"]:
            time.sleep(1)
    webbrowser.open(url)


class _LoadingScreenApi:
    def __init__(self, target_url: str = "") -> None:
        self._target_url = target_url
        self._unreachable = 0
        self._started = False
        self._starting = False

    def health(self) -> dict[str, object]:
        if not self._target_url:
            return {"ok": False, "status": 0, "message": "No local app URL is configured."}
        result = _check_loading_screen_health(self._target_url)
        self._unreachable = 0 if result["ok"] or result["status"] else self._unreachable + 1
        if self._unreachable == _CHECKS_BEFORE_START and not self._started:
            self._started = True
            threading.Thread(target=self._start, name="nullion-window-start", daemon=True).start()
        return {**result, "starting": self._starting}

    def _start(self) -> None:
        self._starting = True
        self._starting = _start_nullion(self._target_url)

    def start_services(self) -> dict[str, object]:
        return {"ok": _start_nullion(self._target_url)}

    def restart_services(self) -> dict[str, object]:
        return _restart_all_services_for_loading_screen()


def _load_mac_window():
    """What only a Mac has, or None. It uses old parts of macOS, and without them Nullion opens in an ordinary window."""
    if sys.platform != "darwin":
        return None
    try:
        from nullion import mac_window

        return mac_window
    except Exception as exc:
        print(f"nullion-webview: opening an ordinary window: {exc}", file=sys.stderr)
        return None


class _WindowShell:
    """The window around the page. On a Mac, MacWindow adds what only a Mac has."""

    def __init__(self, state: WindowState, url: str = "", mac_window=None) -> None:
        self._state = state
        self._url = url
        self._mac_window = mac_window
        self._window = None
        self._mac = None
        self._place_timer: threading.Timer | None = None

    def surround(self, window) -> None:
        self._window = window
        if self._mac_window:
            try:
                self._mac = self._mac_window.MacWindow(window, self._state, version=_webview_version_tag().lstrip("v"),
                                                       colors=page_background)
                window.events.before_show += self._mac.before_show
                window.events.shown += lambda: self._mac_window.on_main_thread(self._mac.set_menus)
            except Exception as exc:
                self._mac = None
                print(f"nullion-webview: the window stays without its Mac parts: {exc}", file=sys.stderr)
        window.state += self.page_changed
        # Not only on closing, because a reload ends this process at once.
        window.events.moved += lambda *_place: self._keep_place_soon()
        window.events.resized += lambda *_size: self._keep_place_soon()

    def _keep_place_soon(self) -> None:
        if self._place_timer:
            self._place_timer.cancel()
        self._place_timer = threading.Timer(0.6, self._keep_place)
        self._place_timer.daemon = True
        self._place_timer.start()

    def _keep_place(self) -> None:
        if self._mac:
            self._mac_window.on_main_thread(self._mac.keep_place)
            return
        window = self._window
        try:
            bounds = [window.x, window.y, window.width, window.height]
        except Exception:
            return  # The window has just been closed.
        if min(bounds[2:]) >= 400 and bounds[0] > -10_000:  # Windows moves a minimized window far away.
            self._state.keep(bounds=[int(value) for value in bounds])

    def page_changed(self, _kind: object, name: str, value: object) -> None:
        """What the page tells its window (tellWindowTo in web_app.py)."""
        told = value if isinstance(value, dict) else {}
        if name == "page":
            theme, needs_you = told.get("theme"), told.get("needs_you")
            self._show_page_state(theme if theme in ("light", "dark") else "",
                                  needs_you if isinstance(needs_you, int) else 0)
        elif name == "notice" and self._mac:
            self._mac_window.on_main_thread(self._mac.ask_for_attention)
        elif name == "start":
            _start_nullion(self._url)  # Never a restart: an update or a running job must not be cut off.

    def _show_page_state(self, theme: str, needs_you: int) -> None:
        self._state.keep(theme=theme)
        if self._mac:
            self._mac_window.on_main_thread(self._mac.set_theme, theme)
            self._mac_window.on_main_thread(self._mac.set_count, needs_you)
        else:
            self._window.set_title(f"({needs_you}) Nullion" if needs_you else "Nullion")


def _computer_is_dark(mac_window=None) -> bool:
    try:
        if mac_window:
            return mac_window.is_dark()
        if os.name == "nt":
            import winreg

            path = r"Software\Microsoft\Windows\CurrentVersion\Themes\Personalize"
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, path) as key:
                return winreg.QueryValueEx(key, "AppsUseLightTheme")[0] == 0
    except (ImportError, OSError):
        pass
    return False


def _window_url(url: str, theme: str, kind: str) -> str:
    """Tells the page its window and its look. The head of the page reads this before it draws anything."""
    parts = urlsplit(url)
    query = f"{parts.query}&" if parts.query else ""
    return urlunsplit(parts._replace(path=parts.path or "/",
                                     query=f"{query}window={kind}&theme={theme or 'auto'}"))


def _loading_html(url: str, *, theme: str = "") -> str:
    from nullion.web_theme import theme_css

    target = json.dumps(url)
    avatar = json.dumps(_avatar_data_url())
    version = json.dumps(_webview_version_tag())
    chosen = f' data-theme="{theme}"' if theme else ""
    return f"""<!doctype html>
<html{chosen}>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Nullion</title>
  <style>
{theme_css()}
    html, body {{ height: 100%; margin: 0; background: var(--bg); color: var(--text); font-family: var(--font); overscroll-behavior: none; }}
    body {{ display: grid; place-items: center; cursor: default; -webkit-user-select: none; user-select: none; }}
    main {{ display: grid; gap: 14px; justify-items: center; width: min(380px, calc(100vw - 48px)); text-align: center; transform: translateY(-12px); }}
    .logo-wrap {{ position: relative; width: 88px; height: 88px; margin-bottom: 6px; display: grid; place-items: center; }}
    .logo-wrap::before {{ content: ""; position: absolute; inset: 0; border-radius: 50%; border: 3px solid var(--surface3); border-top-color: var(--accent); animation: spin 1.05s linear infinite; }}
    .stopped .logo-wrap::before {{ border-color: var(--border); animation: none; }}
    .logo {{ width: 72px; height: 72px; border-radius: 50%; object-fit: cover; display: block; }}
    .title {{ font-size: 24px; font-weight: 700; line-height: 1.2; }}
    .detail {{ min-height: 44px; color: var(--muted); font-size: var(--text-md); line-height: 1.5; }}
    .restart {{ min-width: 150px; height: 40px; padding: 0 20px; border: 0; border-radius: var(--radius); background: var(--accent); color: var(--on-accent); font: inherit; font-size: var(--text-md); font-weight: 600; visibility: hidden; }}
    .stopped .restart {{ visibility: visible; }}
    .restart:focus-visible {{ outline: 2px solid var(--accent-text); outline-offset: 2px; }}
    .version-tag {{ position: fixed; bottom: 20px; left: 0; right: 0; text-align: center; font-size: var(--text-xs); color: var(--muted); }}
    @keyframes spin {{ to {{ transform: rotate(360deg); }} }}
    @media (prefers-reduced-motion: reduce) {{ .logo-wrap::before {{ animation: none; }} }}
  </style>
</head>
<body>
  <main id="start">
    <div class="logo-wrap" aria-hidden="true" id="logo-wrap"></div>
    <div class="title" id="title">Starting Nullion</div>
    <div class="detail" id="detail" role="status"></div>
    <button class="restart" id="restart-btn" type="button">Start Nullion</button>
  </main>
  <div class="version-tag" id="version-tag"></div>
  <script>
    const target = {target};
    const avatar = {avatar};
    const version = {version};
    const healthUrl = new URL('/api/health', target).toString();
    const restartUrl = new URL('/api/restart', target).toString();
    const start = document.getElementById('start');
    const title = document.getElementById('title');
    const detail = document.getElementById('detail');
    const restartBtn = document.getElementById('restart-btn');
    let pollDelay = 450;
    let attempt = 0;
    let redirected = false;
    let starting = false;
    let failed = false;
    let answers = false;  // Something answers there, but not as it should.
    let nativeApi = null;
    let nativeApiPromise = null;

    if (avatar) document.getElementById('logo-wrap').innerHTML = `<img class="logo" src="${{avatar}}" alt="">`;
    if (version) document.getElementById('version-tag').textContent = `Version ${{version}}`;

    function show(stopped, heading, text) {{
      start.classList.toggle('stopped', stopped);
      title.textContent = heading;
      detail.textContent = text;
    }}

    async function waitForNativeApi() {{
      if (nativeApi) return nativeApi;
      if (nativeApiPromise) return nativeApiPromise;
      nativeApiPromise = (async () => {{
      for (let i = 0; i < 40; i += 1) {{
        if (window.pywebview && window.pywebview.api && window.pywebview.api.restart_services) {{
          nativeApi = window.pywebview.api;
          return nativeApi;
        }}
        await new Promise(resolve => setTimeout(resolve, 100));
      }}
      return null;
      }})();
      const resolved = await nativeApiPromise;
      if (!resolved) nativeApiPromise = null;
      return resolved;
    }}

    async function checkHealth() {{
      const api = await waitForNativeApi();
      if (api && api.health) {{
        return api.health();
      }}
      try {{
        const response = await fetch(healthUrl, {{ cache: 'no-store' }});
        return {{
          ok: response.ok,
          status: response.status,
          message: response.ok ? 'Local app is healthy.' : `Health check returned HTTP ${{response.status}}.`,
        }};
      }} catch (error) {{
        return {{
          ok: false,
          status: 0,
          message: error && error.message ? `Cannot reach the local app: ${{error.message}}` : 'Cannot reach the local app.',
        }};
      }}
    }}

    async function pollHealth() {{
      if (redirected) return;
      attempt += 1;
      const result = await checkHealth().catch(() => null);
      if (result && result.ok) {{
        redirected = true;
        window.location.replace(target);
        return;
      }}
      const patience = result && result.starting ? 40 : 8;
      if (failed || starting) {{
        // What the button shows stays until it is over.
      }} else if (attempt >= patience) {{
        restartBtn.disabled = false;
        answers = Boolean(result && result.status);
        restartBtn.textContent = answers ? 'Restart Nullion' : 'Start Nullion';
        show(true, "Nullion doesn't answer", answers ? 'Your chats and jobs are safe.' : 'If an update is running, it comes back by itself.');
      }} else if (attempt >= 4) {{
        show(false, 'Starting Nullion', 'This can take up to a minute.');
      }}
      pollDelay = Math.min(1800, Math.round(pollDelay * 1.18));
      setTimeout(pollHealth, pollDelay);
    }}

    async function restartServices() {{
      restartBtn.disabled = true;
      starting = true;
      failed = false;
      show(false, 'Starting Nullion', 'This can take up to a minute.');
      try {{
        const api = await waitForNativeApi();
        if (api) {{
          const result = await (answers ? api.restart_services() : api.start_services());
          if (!result || result.ok === false) throw new Error((result && result.message) || 'Restart failed');
        }} else {{
          const response = await fetch(restartUrl, {{ method: 'POST', cache: 'no-store' }});
          if (!response.ok) throw new Error('Restart request failed');
        }}
        attempt = 0;
        pollDelay = 500;
      }} catch (error) {{
        failed = true;
        restartBtn.disabled = false;
        show(true, "Nullion wasn't started", 'If an update is running, it comes back by itself. If not, try again or restart this computer.');
      }}
      starting = false;
    }}

    restartBtn.addEventListener('click', restartServices);
    // On a Mac the page fills the title bar as well, so its upper edge moves the window.
    document.addEventListener('mousedown', event => {{
      if (event.button === 0 && event.clientY < 52) window.webkit?.messageHandlers?.nullionHeader?.postMessage(event.detail);
    }});
    setTimeout(pollHealth, 120);
  </script>
</body>
</html>"""


def cli() -> None:
    return run_user_facing_entrypoint(_cli_impl)


def _cli_impl() -> None:
    parser = argparse.ArgumentParser(prog="nullion-webview", description="Open Nullion in a native webview window")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--env-file", default=os.environ.get("NULLION_ENV_FILE"))
    parser.add_argument("--path", default="", help="Path or hash to append to the Web UI URL, e.g. #approvals")
    parser.add_argument("--debug", action="store_true", help="Enable webview debug mode")
    parser.add_argument("--browser-fallback", action="store_true", help="Open the default browser if webview is unavailable")
    parser.add_argument("--width", type=int, default=None, help="Window width in pixels (overrides auto-sizing)")
    parser.add_argument("--height", type=int, default=None, help="Window height in pixels (overrides auto-sizing)")
    args = parser.parse_args()

    _keep_app_identity_to_this_process()
    _load_env(args.env_file)
    _resolve_target_args(args)
    url = _web_base_url(args.host, args.port)
    if args.path:
        suffix = args.path if args.path.startswith(("/", "#", "?")) else f"/{args.path}"
        url = f"{url}{suffix}"

    try:
        import webview
    except ImportError:
        if args.browser_fallback:
            _open_in_browser(url)
            return
        print("nullion-webview: pywebview is not installed. Install with: pip install pywebview", file=sys.stderr)
        sys.exit(1)

    with single_instance("webview") as acquired:
        if acquired:
            _run_webview(args, webview, url)
        else:
            _focus_process(_open_window_pid())


def _keep_app_identity_to_this_process() -> None:
    """The Nullion app names itself in this variable. Programs that the window starts must not take it for theirs."""
    if "CFProcessPath" in os.environ:
        import Foundation

        Foundation.NSBundle.mainBundle()  # macOS reads the variable now and never again.
        del os.environ["CFProcessPath"]


def _run_webview(args, webview, url: str) -> None:
    _write_window_pid()

    icon_path = _webview_icon_path()
    _set_macos_app_icon(icon_path)

    home = _nullion_home()
    state = WindowState(home / "window.json")
    mac_window = _load_mac_window()
    # CLI flags override everything, then comes the last place, then auto / env.
    place: dict[str, int] = {}
    if args.width and args.height:
        width, height = args.width, args.height
    elif not mac_window and (bounds := _last_bounds(webview, state)):  # A Mac window finds its own place.
        place["x"], place["y"], width, height = bounds
    else:
        width, height = _resolve_window_size(webview)

    window = webview.create_window(
        "Nullion",
        html=_loading_html(_window_url(url, state.theme, "mac" if mac_window else "plain"), theme=state.theme),
        width=width,
        height=height,
        **place,
        min_size=(920, 620),
        background_color=page_background(state.theme == "dark" if state.theme else _computer_is_dark(mac_window)),
        text_select=True,
        zoomable=True,
        js_api=_LoadingScreenApi(url),
    )
    _WindowShell(state, url, mac_window).surround(window)
    try:
        # Not private, so that the page finds its own switches again. It keeps no chats, and the web app marks
        # every answer with "no-store", so nothing readable is written to the disk either.
        webview.start(debug=args.debug, icon=icon_path, private_mode=False, storage_path=str(home / "window"))
    except webview.WebViewException:
        if not args.browser_fallback:
            raise
        _open_in_browser(url)


if __name__ == "__main__":
    cli()
