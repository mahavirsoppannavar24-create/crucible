from __future__ import annotations

import json
import os
import queue
import subprocess
import sys
import textwrap
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from crucible_sdk import Claim, CrucibleError
from crucible_sdk import plugin as plugin_module
from crucible_sdk.plugin import (
    Call,
    InvalidParams,
    Plugin,
    PluginError,
    RequestCancelled,
    SessionResult,
)

TIMEOUT = 10.0


class Host:
    """Drives a Plugin over real pipes from the host's side of the protocol."""

    def __init__(self, plugin: Plugin) -> None:
        to_plugin_r, self._to_plugin_w = os.pipe()
        from_plugin_r, from_plugin_w = os.pipe()
        self.plugin = plugin
        self._in: IO[bytes] = os.fdopen(self._to_plugin_w, "wb", buffering=0)
        self._out: IO[bytes] = os.fdopen(from_plugin_r, "rb")
        self.exit_code: int | None = None
        self._messages: queue.Queue[dict[str, Any] | None] = queue.Queue()
        plugin_reader = os.fdopen(to_plugin_r, "rb")
        plugin_writer = os.fdopen(from_plugin_w, "wb")

        def serve() -> None:
            try:
                self.exit_code = plugin.serve(plugin_reader, plugin_writer)
            finally:
                plugin_writer.close()
                plugin_reader.close()

        self._server = threading.Thread(target=serve, daemon=True)
        self._server.start()
        self._pump = threading.Thread(target=self._read_loop, daemon=True)
        self._pump.start()
        self._next_id = 0
        self.raw_lines: list[bytes] = []

    def _read_loop(self) -> None:
        for raw in self._out:
            self.raw_lines.append(raw)
            self._messages.put(json.loads(raw))
        self._messages.put(None)

    def send_raw(self, data: bytes) -> None:
        self._in.write(data)

    def send(self, message: dict[str, Any]) -> None:
        self.send_raw(json.dumps(message).encode() + b"\n")

    def request(self, method: str, params: Any = None, rid: int | str | None = None) -> int | str:
        if rid is None:
            self._next_id += 1
            rid = self._next_id
        msg: dict[str, Any] = {"jsonrpc": "2.0", "id": rid, "method": method}
        if params is not None:
            msg["params"] = params
        self.send(msg)
        return rid

    def notify(self, method: str, params: Any = None) -> None:
        msg: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            msg["params"] = params
        self.send(msg)

    def recv(self) -> dict[str, Any]:
        msg = self._messages.get(timeout=TIMEOUT)
        assert msg is not None, "plugin closed its output"
        return msg

    def recv_response(self, rid: int | str | None) -> dict[str, Any]:
        """The next response with this id; notifications seen first go to .notifications."""
        while True:
            msg = self.recv()
            if "method" in msg:
                self.notifications.append(msg)
                continue
            assert msg.get("id") == rid, msg
            return msg

    notifications: list[dict[str, Any]]

    def call(self, method: str, params: Any = None) -> dict[str, Any]:
        return self.recv_response(self.request(method, params))

    def initialize(self, config: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.call(
            "initialize",
            {"protocol": "1", "crucible": "0.1.0", "plugin": "p", "config": config or {}},
        )

    def finish(self, *, orderly: bool = True) -> int:
        if orderly:
            assert self.call("shutdown")["result"] is None
        self.notify("exit")
        self._server.join(TIMEOUT)
        assert not self._server.is_alive()
        assert self.exit_code is not None
        return self.exit_code

    def close(self) -> None:
        self._in.close()
        self._server.join(TIMEOUT)
        self._out.close()


@pytest.fixture
def make_host() -> Iterator[Any]:
    hosts: list[Host] = []

    def factory(plugin: Plugin) -> Host:
        h = Host(plugin)
        h.notifications = []
        hosts.append(h)
        return h

    yield factory
    for h in hosts:
        h.close()


def full_plugin(**kwargs: Any) -> Plugin:
    p = Plugin("test-plugin", **kwargs)

    @p.target
    def run_session(call: Call) -> SessionResult:
        call.claim("success", "done", final=True)
        return SessionResult(output={"echo": call.params["session"]["input"]}, exit_code=0)

    @p.probe
    def snapshot(call: Call) -> list[dict[str, Any]]:
        return [{"id": "a", "phase": call.params["phase"]}]

    @p.step
    def run_step(call: Call) -> None:
        if call.params.get("fail"):
            raise PluginError(-32010, "step failed", {"step": call.params.get("step")})

    @p.extractor
    def extract(call: Call) -> list[Claim]:
        return [Claim("unknown", data={"v": call.params["payload"]})]

    return p


def test_lifecycle_and_capabilities(make_host: Any) -> None:
    host = make_host(full_plugin())
    res = host.initialize({"dsn": "x"})
    assert res["result"] == {
        "protocol": "1",
        "capabilities": ["target", "probe", "step", "extractor"],
    }
    assert host.plugin.initialize_params is not None
    assert host.plugin.initialize_params.config == {"dsn": "x"}
    assert host.finish() == 0


def test_capabilities_reflect_registered_handlers(make_host: Any) -> None:
    p = Plugin("only-probe")

    @p.probe
    def snapshot(call: Call) -> list[dict[str, Any]]:
        return []

    host = make_host(p)
    assert host.initialize()["result"]["capabilities"] == ["probe"]
    err = host.call("target/runSession", {"session": {}})["error"]
    assert err["code"] == plugin_module.METHOD_NOT_FOUND


def test_target_probe_step_extractor_results(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    assert host.call("target/prepare", {"trial": {}})["result"] == {}
    res = host.call("target/runSession", {"session": {"key": "booker#0", "input": {"q": 1}}})
    assert res["result"] == {"status": "completed", "output": {"echo": {"q": 1}}, "exitCode": 0}
    assert host.call("probe/snapshot", {"phase": "before"})["result"] == {
        "rows": [{"id": "a", "phase": "before"}]
    }
    assert host.call("step/run", {"step": "s"})["result"] == {}
    failed = host.call("step/run", {"step": "s", "fail": True})["error"]
    assert failed == {"code": -32010, "message": "step failed", "data": {"step": "s"}}
    claims = host.call("extractor/extract", {"payload": [1, "two"]})["result"]["claims"]
    assert claims == [{"outcome": "unknown", "data": {"v": [1, "two"]}, "final": False}]
    host.finish()


def test_claims_are_notified_to_the_host_for_the_calling_session(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    host.call("target/runSession", {"session": {"key": "booker#1", "input": None}})
    claim_msgs = [n for n in host.notifications if n["method"] == "session/claim"]
    assert claim_msgs == [
        {
            "jsonrpc": "2.0",
            "method": "session/claim",
            "params": {
                "session": "booker#1",
                "claim": {"outcome": "success", "summary": "done", "final": True},
            },
        }
    ]
    host.finish()


def test_claims_echo_the_unique_session_id_when_the_host_sends_one(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    sid = "20261210T161900Z-7f3a9c21/booking/3/booker#1/1"
    host.call("target/runSession", {"session": {"id": sid, "key": "booker#1", "input": None}})
    claim_msgs = [n for n in host.notifications if n["method"] == "session/claim"]
    assert [m["params"]["session"] for m in claim_msgs] == [sid]
    host.finish()


def test_concurrent_sessions_with_one_key_claim_under_their_own_ids(make_host: Any) -> None:
    # Two trials of one run each have a "booker#0" in flight at the same time;
    # only the host-assigned id tells their claims apart.
    barrier = threading.Barrier(2, timeout=TIMEOUT)
    p = Plugin("p")

    @p.target
    def run_session(call: Call) -> SessionResult:
        barrier.wait()  # both sessions are running before either claims
        call.claim("success", f"trial {call.params['session']['trial']['index']}", final=True)
        barrier.wait()
        return SessionResult()

    host = make_host(p)
    host.initialize()
    ids = {
        index: f"20261210T161900Z-7f3a9c21/booking/{index}/booker#0/{index + 1}" for index in (0, 1)
    }
    rids = {
        host.request(
            "target/runSession",
            {"session": {"id": ids[index], "key": "booker#0", "trial": {"index": index}}},
        ): index
        for index in (0, 1)
    }
    responses: list[dict[str, Any]] = []
    while len(responses) < 2:
        msg = host.recv()
        if "method" in msg:
            host.notifications.append(msg)
        else:
            responses.append(msg)
    assert sorted(rids[r["id"]] for r in responses) == [0, 1]
    assert all("result" in r for r in responses)
    claimed = {
        n["params"]["session"]: n["params"]["claim"]["summary"]
        for n in host.notifications
        if n["method"] == "session/claim"
    }
    assert claimed == {ids[0]: "trial 0", ids[1]: "trial 1"}
    host.finish()


def trial_ctx(index: int, attempt: int = 1) -> dict[str, Any]:
    return {"run": "r1", "scenario": "booking", "index": index, "attempt": attempt, "seed": "0x1"}


def config_echo_plugin() -> Plugin:
    p = Plugin("config-echo")

    @p.target
    def run_session(call: Call) -> SessionResult:
        return SessionResult(output=dict(call.config))

    @p.probe
    def snapshot(call: Call) -> list[dict[str, Any]]:
        return [dict(call.config)]

    @p.step
    def run_step(call: Call) -> dict[str, Any]:
        return {"config": dict(call.config)}

    @p.extractor
    def extract(call: Call) -> list[Claim]:
        return [Claim("unknown", data=dict(call.config))]

    return p


def test_call_config_is_the_per_request_config_not_the_initialize_config(make_host: Any) -> None:
    host = make_host(config_echo_plugin())
    host.initialize({"from": "initialize"})
    probe = host.call(
        "probe/snapshot",
        {"probe": "rows", "phase": "after", "config": {"query": "q"}, "trial": trial_ctx(0)},
    )
    assert probe["result"] == {"rows": [{"query": "q"}]}
    step = host.call("step/run", {"phase": "setup", "step": "s", "config": {"n": 1}})
    assert step["result"] == {"config": {"n": 1}}
    extracted = host.call("extractor/extract", {"session": {"key": "a#0"}, "config": {"m": 2}})
    assert extracted["result"]["claims"][0]["data"] == {"m": 2}
    # A request without config sees an empty mapping, never the initialize config.
    assert host.call("step/run", {"phase": "setup", "step": "s"})["result"] == {"config": {}}
    assert host.plugin.initialize_params is not None
    assert host.plugin.initialize_params.config == {"from": "initialize"}
    host.finish()


def test_sessions_see_the_target_config_their_trial_was_prepared_with(make_host: Any) -> None:
    host = make_host(config_echo_plugin())
    host.initialize()
    # Trials 0 and 1 of one run, and a retried attempt of trial 0, are all
    # prepared in this process with different configurations.
    for trial, endpoint in ((trial_ctx(0), "a"), (trial_ctx(1), "b"), (trial_ctx(0, 2), "c")):
        res = host.call("target/prepare", {"trial": trial, "config": {"endpoint": endpoint}})
        assert res["result"] == {}

    def session_output(trial: dict[str, Any]) -> Any:
        res = host.call(
            "target/runSession", {"session": {"id": "x", "key": "booker#0", "trial": trial}}
        )
        return res["result"]["output"]

    assert session_output(trial_ctx(1)) == {"endpoint": "b"}
    assert session_output(trial_ctx(0)) == {"endpoint": "a"}
    assert session_output(trial_ctx(0, 2)) == {"endpoint": "c"}
    assert session_output(trial_ctx(7)) == {}
    host.finish()


def test_prepare_handler_and_session_share_the_trial_config(make_host: Any) -> None:
    p = config_echo_plugin()
    prepared: list[Any] = []

    @p.prepare
    def prepare(call: Call) -> None:
        prepared.append(dict(call.config))

    host = make_host(p)
    host.initialize()
    host.call("target/prepare", {"trial": trial_ctx(3), "config": {"endpoint": "x"}})
    assert prepared == [{"endpoint": "x"}]
    res = host.call("target/runSession", {"session": {"key": "s#0", "trial": trial_ctx(3)}})
    assert res["result"]["output"] == {"endpoint": "x"}
    host.finish()


def test_config_that_is_not_an_object_is_invalid_params(make_host: Any) -> None:
    host = make_host(config_echo_plugin())
    host.initialize()
    err = host.call("target/prepare", {"trial": trial_ctx(0), "config": [1]})["error"]
    assert err["code"] == plugin_module.INVALID_PARAMS
    err = host.call("step/run", {"config": "x"})["error"]
    assert err["code"] == plugin_module.INVALID_PARAMS
    host.finish()


def test_module_level_notify_claim_requires_a_running_server() -> None:
    with pytest.raises(CrucibleError, match="no plugin server"):
        plugin_module.notify_claim("s#0", {"outcome": "success"})


def test_module_level_notify_claim_uses_the_running_server(make_host: Any) -> None:
    p = Plugin("p")
    seen = threading.Event()

    @p.step
    def run_step(call: Call) -> None:
        plugin_module.notify_claim("worker#2", Claim("pending"))
        seen.set()

    host = make_host(p)
    host.initialize()
    host.call("step/run", {})
    assert seen.is_set()
    note = next(n for n in host.notifications if n["method"] == "session/claim")
    assert note["params"]["session"] == "worker#2"
    host.finish()


def test_log_notifications(make_host: Any) -> None:
    p = Plugin("p")

    @p.step
    def run_step(call: Call) -> None:
        call.log("warn", "careful")
        with pytest.raises(ValueError, match="level"):
            call.log("loud", "nope")

    host = make_host(p)
    host.initialize()
    assert host.call("step/run", {})["result"] == {}
    assert host.notifications[0]["params"] == {"level": "warn", "message": "careful"}
    host.finish()


def test_requests_before_initialize_and_repeated_initialize(make_host: Any) -> None:
    host = make_host(full_plugin())
    assert host.call("step/run", {})["error"]["code"] == plugin_module.NOT_INITIALIZED
    assert host.call("shutdown")["error"]["code"] == plugin_module.NOT_INITIALIZED
    assert host.initialize()["result"]["protocol"] == "1"
    assert host.initialize()["error"]["code"] == plugin_module.INVALID_REQUEST
    host.finish()


def test_unsupported_protocol_is_refused(make_host: Any) -> None:
    host = make_host(full_plugin())
    res = host.call("initialize", {"protocol": "9"})
    assert res["error"]["code"] == plugin_module.UNSUPPORTED_PROTOCOL
    assert host.call("step/run", {})["error"]["code"] == plugin_module.NOT_INITIALIZED


def test_initializer_can_refuse_configuration(make_host: Any) -> None:
    p = full_plugin()

    @p.initializer
    def check(init: plugin_module.InitializeParams) -> None:
        if "dsn" not in init.config:
            raise PluginError(-32020, "config.dsn is required")

    host = make_host(p)
    res = host.initialize({})
    assert res["error"] == {"code": -32020, "message": "config.dsn is required"}
    assert host.initialize({"dsn": "x"})["result"]["protocol"] == "1"


def test_requests_after_shutdown_are_refused_and_exit_code_reflects_orderly_stop(
    make_host: Any,
) -> None:
    host = make_host(full_plugin())
    host.initialize()
    assert host.call("shutdown")["result"] is None
    assert host.call("step/run", {})["error"]["code"] == plugin_module.INVALID_REQUEST
    assert host.finish(orderly=False) == 0


def test_exit_without_shutdown_is_a_failure_exit(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    assert host.finish(orderly=False) == 1


def test_eof_without_exit_is_a_failure_exit(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    host._in.close()
    host._server.join(TIMEOUT)
    assert host.exit_code == 1


def test_error_taxonomy(make_host: Any) -> None:
    p = full_plugin()

    @p.initializer
    def noop(init: plugin_module.InitializeParams) -> None:
        return None

    host = make_host(p)
    host.initialize()
    assert host.call("nope/nope", {})["error"]["code"] == plugin_module.METHOD_NOT_FOUND
    assert host.call("step/run", [1, 2])["error"]["code"] == plugin_module.INVALID_PARAMS
    host.send_raw(b"{not json\n")
    parse_error = host.recv()
    assert parse_error["id"] is None
    assert parse_error["error"]["code"] == plugin_module.PARSE_ERROR
    assert "not valid JSON" in parse_error["error"]["message"]
    host.send_raw(b'{"jsonrpc":"2.0","id":7,"method":"step/run","params":{"x":NaN}}\n')
    assert host.recv()["error"]["code"] == plugin_module.PARSE_ERROR
    host.send_raw(b"\xff\xfe\n")
    assert host.recv()["error"]["code"] == plugin_module.PARSE_ERROR
    host.send_raw(b"[]\n")
    assert host.recv()["error"]["code"] == plugin_module.INVALID_REQUEST
    host.send_raw(b'{"jsonrpc":"1.0","id":3,"method":"x"}\n')
    bad_version = host.recv()
    assert bad_version["id"] == 3 and bad_version["error"]["code"] == plugin_module.INVALID_REQUEST
    host.send_raw(b'{"jsonrpc":"2.0","id":true,"method":"step/run"}\n')
    bad_id = host.recv()
    assert bad_id["id"] is None and bad_id["error"]["code"] == plugin_module.INVALID_REQUEST
    host.send_raw(b"[" * 200000 + b"\n")
    assert host.recv()["error"]["code"] == plugin_module.PARSE_ERROR
    # Still serving.
    assert host.call("step/run", {})["result"] == {}
    host.finish()


def test_unknown_notifications_get_no_response(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    host.notify("workspace/whatever", {"a": 1})
    host.notify("$/cancelRequest", {"id": 12345})
    host.notify("$/cancelRequest", "garbage")
    assert host.call("step/run", {})["result"] == {}
    host.finish()


def test_handler_exceptions_become_internal_errors_and_do_not_stop_the_server(
    make_host: Any,
) -> None:
    p = Plugin("p")

    @p.step
    def boom(call: Call) -> None:
        if call.params.get("kind") == "unserialisable":
            raise_in_result()
        raise RuntimeError("kaput")

    def raise_in_result() -> None:
        raise InvalidParams("bad thing", {"field": "x"})

    @p.probe
    def snapshot(call: Call) -> Any:
        return "not a list" if call.params.get("kind") == "str" else [{"x": {1, 2}}]

    host = make_host(p)
    host.initialize()
    err = host.call("step/run", {})["error"]
    assert err["code"] == plugin_module.INTERNAL_ERROR and "kaput" in err["message"]
    err = host.call("step/run", {"kind": "unserialisable"})["error"]
    assert err == {
        "code": plugin_module.INVALID_PARAMS,
        "message": "bad thing",
        "data": {"field": "x"},
    }
    assert (
        host.call("probe/snapshot", {"kind": "str"})["error"]["code"]
        == plugin_module.INTERNAL_ERROR
    )
    assert host.call("probe/snapshot", {})["error"]["code"] == plugin_module.INTERNAL_ERROR
    assert (
        host.call("probe/snapshot", {"kind": "str"})["error"]["code"]
        == plugin_module.INTERNAL_ERROR
    )
    host.finish()


def test_plugin_defined_error_codes_are_range_checked() -> None:
    with pytest.raises(ValueError, match="-32000"):
        PluginError(-1, "x")
    with pytest.raises(ValueError, match="-32000"):
        PluginError(-32100, "x")
    assert PluginError(-32099, "ok").code == -32099


def test_registering_a_method_twice_is_refused() -> None:
    p = Plugin("p")

    @p.step
    def first(call: Call) -> None:
        return None

    with pytest.raises(ValueError, match="already registered"):

        @p.step
        def second(call: Call) -> None:
            return None


def test_invalid_target_status_is_an_internal_error(make_host: Any) -> None:
    p = Plugin("p")

    @p.target
    def run_session(call: Call) -> SessionResult:
        return SessionResult(status="exploded")

    host = make_host(p)
    host.initialize()
    err = host.call("target/runSession", {"session": {}})["error"]
    assert err["code"] == plugin_module.INTERNAL_ERROR and "status" in err["message"]
    host.finish()


def test_requests_run_concurrently(make_host: Any) -> None:
    barrier = threading.Barrier(2, timeout=TIMEOUT)
    p = Plugin("p")

    @p.step
    def rendezvous(call: Call) -> dict[str, Any]:
        # Both handlers must be running at once for the barrier to open.
        barrier.wait()
        return {"who": call.params["who"]}

    host = make_host(p)
    host.initialize()
    a = host.request("step/run", {"who": "a"})
    b = host.request("step/run", {"who": "b"})
    got = {m["id"]: m for m in (host.recv(), host.recv())}
    assert got[a]["result"] == {"who": "a"}
    assert got[b]["result"] == {"who": "b"}
    host.finish()


def test_cancel_request_interrupts_a_waiting_handler(make_host: Any) -> None:
    started = threading.Event()
    p = Plugin("p")

    @p.target
    def run_session(call: Call) -> SessionResult:
        started.set()
        while not call.cancelled.wait(0.01):
            pass
        call.raise_if_cancelled()
        return SessionResult()

    host = make_host(p)
    host.initialize()
    rid = host.request("target/runSession", {"session": {}})
    assert started.wait(TIMEOUT)
    host.notify("$/cancelRequest", {"id": rid})
    res = host.recv_response(rid)
    assert res["error"]["code"] == plugin_module.REQUEST_CANCELLED
    host.finish()


def test_cancelling_a_finished_request_is_harmless(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.initialize()
    rid = host.request("step/run", {})
    host.recv_response(rid)
    host.notify("$/cancelRequest", {"id": rid})
    assert host.call("step/run", {})["result"] == {}
    host.finish()


def test_exit_cancels_in_flight_handlers_and_waits_for_them(make_host: Any) -> None:
    started = threading.Event()
    finished = threading.Event()
    p = Plugin("p", exit_grace=TIMEOUT)

    @p.step
    def slow(call: Call) -> None:
        started.set()
        call.cancelled.wait(TIMEOUT)
        finished.set()
        raise RequestCancelled

    host = make_host(p)
    host.initialize()
    host.request("step/run", {})
    assert started.wait(TIMEOUT)
    host.call("shutdown")
    host.notify("exit")
    host._server.join(TIMEOUT)
    assert finished.is_set()
    assert host.exit_code == 0


def test_duplicate_in_flight_request_id_is_refused(make_host: Any) -> None:
    release = threading.Event()
    started = threading.Event()
    p = Plugin("p")

    @p.step
    def hold(call: Call) -> None:
        started.set()
        release.wait(TIMEOUT)

    host = make_host(p)
    host.initialize()
    host.request("step/run", {}, rid="same")
    assert started.wait(TIMEOUT)
    host.request("step/run", {}, rid="same")
    err = host.recv()
    assert err["id"] == "same" and err["error"]["code"] == plugin_module.INVALID_REQUEST
    release.set()
    assert host.recv()["result"] == {}
    host.finish()


def test_overlong_lines_are_rejected_and_the_stream_resynchronises(make_host: Any) -> None:
    host = make_host(full_plugin(max_line_bytes=2048))
    host.initialize()
    host.send_raw(b"x" * 100_000 + b"\n")
    assert host.recv()["error"]["code"] == plugin_module.INVALID_REQUEST
    # A line of exactly the limit is accepted as a line; being garbage it fails as JSON.
    host.send_raw(b"y" * 2048 + b"\n")
    assert host.recv()["error"]["code"] == plugin_module.PARSE_ERROR
    host.send_raw(b"z" * 2049 + b"\n")
    assert "maximum" in host.recv()["error"]["message"]
    assert host.call("step/run", {})["result"] == {}
    host.finish()


def test_oversized_responses_are_replaced_by_an_error(make_host: Any) -> None:
    p = Plugin("p", max_line_bytes=4096)

    @p.step
    def big(call: Call) -> dict[str, Any]:
        return {"blob": "x" * 10_000}

    host = make_host(p)
    host.initialize()
    err = host.call("step/run", {})["error"]
    assert err["code"] == plugin_module.INTERNAL_ERROR and "maximum line size" in err["message"]
    host.finish()


def test_crlf_and_blank_lines_are_tolerated(make_host: Any) -> None:
    host = make_host(full_plugin())
    host.send_raw(b"\n\r\n")
    host.send_raw(b'{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocol":"1"}}\r\n')
    assert host.recv()["result"]["protocol"] == "1"
    host.finish()


json_values = st.recursive(
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(),
    lambda inner: st.lists(inner, max_size=4) | st.dictionaries(st.text(), inner, max_size=4),
    max_leaves=15,
)


@given(st.lists(json_values, min_size=1, max_size=5))
@settings(
    max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
def test_any_json_payload_survives_framing_one_response_per_request(
    make_host: Any, payloads: list[Any]
) -> None:
    host = make_host(full_plugin())
    host.initialize()
    ids = [host.request("extractor/extract", {"payload": p}) for p in payloads]
    seen: dict[int | str, Any] = {}
    for _ in ids:
        msg = host.recv()
        seen[msg["id"]] = msg["result"]["claims"][0]["data"]["v"]
    assert [seen[i] for i in ids] == payloads
    # Exactly one physical line per message, even with U+2028 and friends in the data.
    for raw in host.raw_lines:
        assert raw.endswith(b"\n") and raw.count(b"\n") == 1
        assert raw.isascii()
    host.finish()


@given(st.lists(st.binary(max_size=200).filter(lambda b: b"\n" not in b), max_size=8))
@settings(
    max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
def test_arbitrary_garbage_never_stops_the_server_and_always_gets_one_error_each(
    make_host: Any, lines: list[bytes]
) -> None:
    host = make_host(full_plugin())
    host.initialize()
    expected = 0
    for line in lines:
        host.send_raw(line + b"\n")
        if line.removesuffix(b"\r").strip():
            expected += 1
    for _ in range(expected):
        msg = host.recv()
        assert msg["id"] is None
        assert msg["error"]["code"] in (plugin_module.PARSE_ERROR, plugin_module.INVALID_REQUEST)
    assert host.call("step/run", {})["result"] == {}
    host.finish()


def test_run_keeps_stray_prints_off_the_protocol_stream(tmp_path: Path) -> None:
    script = tmp_path / "plugin_main.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            from crucible_sdk.plugin import Call, Plugin

            plugin = Plugin("stdio-plugin")

            @plugin.step
            def run_step(call):
                print("stray output from a library")
                sys.stdout.write("more stray output\\n")
                return {"ok": True}

            raise SystemExit(plugin.run())
            """
        )
    )
    proc = subprocess.Popen(
        [sys.executable, str(script)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert proc.stdin is not None and proc.stdout is not None
    msgs = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocol": "1"}},
        {"jsonrpc": "2.0", "id": 2, "method": "step/run", "params": {}},
        {"jsonrpc": "2.0", "id": 3, "method": "shutdown"},
        {"jsonrpc": "2.0", "method": "exit"},
    ]
    stdout, stderr = proc.communicate(
        "".join(json.dumps(m) + "\n" for m in msgs).encode(), timeout=60
    )
    assert proc.returncode == 0
    replies = [json.loads(line) for line in stdout.splitlines()]
    assert [r["id"] for r in replies] == [1, 2, 3]
    assert replies[1]["result"] == {"ok": True}
    assert b"stray output from a library" in stderr and b"more stray output" in stderr
