"""Run an opt-in, same-model browser comparison using a disposable Docker profile."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
from urllib.request import urlopen

PREFIX = "NULLION_BROWSER_PILOT "
CASES = ("delayed_quote", "enterprise_hours", "open_signed_in_quote")


def stage_client(home: Path):
    from nullion.credential_store import _cipher_for
    from nullion.model_clients import (
        CodexResponsesModelClient,
        _extract_chatgpt_account_id,
        _jwt_is_expired,
    )

    with urlopen("http://127.0.0.1:8753/api/config", timeout=5) as response:
        settings = json.load(response)
    if settings.get("model_provider") != "codex" or not settings.get("model_name"):
        raise RuntimeError("This pilot currently supports the stage Codex provider.")
    database = home / "runtime.db"
    if not (home / "credentials.key").is_file():
        raise RuntimeError("The stage credential key must already exist.")
    with sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True, timeout=5) as conn:
        row = conn.execute("SELECT payload FROM encrypted_credentials LIMIT 1").fetchone()
    if row is None:
        raise RuntimeError("No stage provider credential is available.")
    credentials = json.loads(_cipher_for(database).decrypt(row[0].encode("ascii")))
    token = (credentials.get("keys") or {}).get("codex") or credentials.get("api_key")
    account = _extract_chatgpt_account_id(token or "")
    if not account or _jwt_is_expired(token):
        raise RuntimeError("The stage Codex access token is unavailable or expired.")

    class PilotClient(CodexResponsesModelClient):
        def _refresh_access_token_after_401(self):
            return False

    return PilotClient(api_key=token, account_id=account, model=settings["model_name"],
                       reasoning_effort=settings.get("reasoning_effort"))


def check_quota(client):
    # The upstream Codex client uses this same account usage source.
    from urllib.request import Request

    request = Request("https://chatgpt.com/backend-api/wham/usage", headers=client._headers())
    with urlopen(request, timeout=10) as response:
        quota = json.load(response).get("rate_limit") or {}
    windows = [window["used_percent"] for name in ("primary_window", "secondary_window")
               if isinstance(window := quota.get(name), dict)
               and isinstance(window.get("used_percent"), (int, float))]
    if not windows or quota.get("limit_reached") or max(windows) >= 80:
        raise RuntimeError("Could not verify the 20% stage model quota floor.")
    return max(windows)


def serve_trial(process, client, evidence, *, call_limit):
    calls = 0
    highest_usage = check_quota(client)
    write = lambda record: print(json.dumps(record, ensure_ascii=False), file=process.stdin, flush=True)
    results = []
    for line in process.stdout:
        if not line.startswith(PREFIX):
            continue
        message = json.loads(line[len(PREFIX):])
        if message["kind"] == "action":
            print(json.dumps(message, ensure_ascii=False), flush=True)
            continue
        if message["kind"] == "trial":
            results.append(message["result"])
            print(json.dumps(message["result"], ensure_ascii=False), flush=True)
            evidence.write(json.dumps(message["result"], ensure_ascii=False) + "\n")
            evidence.flush()
            continue
        if message["kind"] != "model":
            raise RuntimeError("Unexpected browser pilot message.")
        if calls >= call_limit:
            write({"error": "pilot_model_call_cap"})
            continue
        started = time.monotonic()
        try:
            if calls and calls % 4 == 0:
                highest_usage = max(highest_usage, check_quota(client))
            request = message["request"]
            if len(json.dumps(request)) > 3_000_000:
                raise ValueError("pilot_model_payload_too_large")
            calls += 1
            response = client.create(messages=request["messages"], tools=request["tools"],
                                     system=request["system"], max_tokens=8192, timeout=60)
            write({"response": response})
        except Exception as error:
            status = re.search(r"HTTP (\d{3})", str(error))
            code = int(status[1]) if status else getattr(error, "code", None)
            write({"error": type(error).__name__, "http_status": code})
            if code in (401, 402, 403, 429) or "quota floor" in str(error):
                raise RuntimeError(f"Stage provider stopped the comparison (HTTP {code or 'unknown'}).") from None
        finally:
            print(f"Model request {calls}/{call_limit} returned in {time.monotonic()-started:.1f}s.",
                  file=sys.stderr, flush=True)
    return results, calls, highest_usage


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, action="append", required=True)
    parser.add_argument("--engine", choices=("stagehand", "browser_use"), action="append")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--stage-home", type=Path, default=Path.home() / ".nullion-stage")
    parser.add_argument("--model-call-cap", type=int, default=32)
    parser.add_argument("--image", default="nullion-e2e:local")
    args = parser.parse_args()
    if os.environ.get("NULLION_LIVE_STAGEHAND_PILOT") != "1":
        parser.error("Set NULLION_LIVE_STAGEHAND_PILOT=1 to authorize stage model calls.")
    if not 2 <= args.model_call_cap <= 40:
        parser.error("Choose a model-call cap between 2 and 40.")

    repo = Path(__file__).resolve().parents[1]
    cases = list(dict.fromkeys(args.case))
    engines = list(dict.fromkeys(args.engine or ("stagehand", "browser_use")))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    client = stage_client(args.stage_home.resolve())
    revision = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
    stage = {"kind": "setup", "revision": revision, "model": client.model, "provider": "codex",
             "reasoning_effort": client.reasoning_effort, "cases": cases, "engines": engines,
             "started": datetime.now(timezone.utc).isoformat()}
    print(json.dumps(stage), flush=True)
    container = "nullion-stagehand-pilot-" + os.urandom(5).hex()
    command = [
        "docker", "run", "--rm", "-i", "--name", container, "--shm-size=1g",
        "-v", f"{repo}:/checkout:ro", "-e", "NULLION_HOME=/tmp/pilot-home",
        "-e", "PYTHONUNBUFFERED=1", "-e", "ANONYMIZED_TELEMETRY=false",
        "-e", f"NULLION_PILOT_MODEL={client.model}",
        "-e", "NULLION_PILOT_ENGINES=" + ",".join(engines),
        args.image, "bash", "-ec",
        "mkdir /tmp/candidate; tar -C /checkout --exclude=./.git --exclude=./.e2e-artifacts -cf - ."
        " | tar -C /tmp/candidate -xf -; cd /tmp/candidate;"
        " python -m pip --disable-pip-version-check -q install --no-build-isolation . stagehand==4.5.0 >&2;"
        ' python -u -m tests.e2e.test_stagehand_pilot "$@"',
        "pilot", *cases,
    ]
    with args.output.open("x", encoding="utf-8") as evidence, subprocess.Popen(
        command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8"
    ) as process:
        try:
            evidence.write(json.dumps(stage) + "\n")
            evidence.flush()
            results, calls, used = serve_trial(process, client, evidence, call_limit=args.model_call_cap)
            summary = {"kind": "summary", "trials": len(results), "model_calls": calls,
                       "max_quota_used_percent": used}
            print(json.dumps(summary), flush=True)
            evidence.write(json.dumps(summary) + "\n")
            if process.wait(timeout=20) or len(results) != len(engines) * len(cases):
                raise RuntimeError("The browser pilot did not complete all pairs.")
        finally:
            if process.poll() is None:
                subprocess.run(["docker", "rm", "-f", container], capture_output=True, timeout=12)
            client.close()


if __name__ == "__main__":
    main()
