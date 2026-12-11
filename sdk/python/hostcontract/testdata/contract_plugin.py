"""Plugin driven by the host contract tests (test code only).

Usage: contract_plugin.py SESSIONS REF

Every target/runSession waits until SESSIONS sessions are running at once,
reports one claim, and returns only after every session has sent its claim,
so that each claim reaches the host while all sessions with the same key
are still in flight. REF selects how the claim names its
session: "id" uses Call.claim (the SDK's behaviour); "key" sends the bare
session key, which the host must refuse as ambiguous.
"""

from __future__ import annotations

import sys
import threading
from typing import Any

from crucible_sdk import Claim
from crucible_sdk.plugin import Call, Plugin, SessionResult

plugin = Plugin("contract")
sessions, ref = int(sys.argv[1]), sys.argv[2]
everyone_running = threading.Barrier(sessions, timeout=30)
everyone_claimed = threading.Barrier(sessions, timeout=30)


@plugin.target
def run_session(call: Call) -> SessionResult:
    everyone_running.wait()
    trial = call.trial or {}
    data = {"index": trial.get("index"), "config": dict(call.config)}
    summary = f"trial {trial.get('index')}"
    if ref == "id":
        call.claim("success", summary, data=data, final=True)
    else:
        key = call.session_key or ""
        plugin.notify_claim(key, Claim("success", summary, data=data, final=True))
    everyone_claimed.wait()
    return SessionResult(output={"config": dict(call.config)})


@plugin.probe
def snapshot(call: Call) -> list[dict[str, Any]]:
    return [{"probe": call.params.get("probe"), "phase": call.params.get("phase"), **call.config}]


if __name__ == "__main__":
    raise SystemExit(plugin.run())
