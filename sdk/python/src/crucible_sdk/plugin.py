"""A Crucible plugin server: JSON-RPC 2.0 over newline-delimited JSON on stdio.

A plugin is a process the host starts to provide a target adapter, state
probes, setup/teardown steps or claim extractors in any language. This module
implements the protocol framing and lifecycle so that a plugin is a handful of
decorated functions::

    from crucible_sdk.plugin import Call, Plugin, SessionResult

    plugin = Plugin("my-agent")

    @plugin.target
    def run_session(call: Call) -> SessionResult:
        call.claim("success", "done", final=True)
        return SessionResult(status="completed", output={"ok": True})

    if __name__ == "__main__":
        raise SystemExit(plugin.run())

Protocol summary (the host is the client, the plugin the server): one JSON
object per line in UTF-8, at most 16 MiB per line; standard output carries
only protocol messages and standard error is logged by the host. The host
sends ``initialize``, then any number of ``target/prepare``,
``target/runSession``, ``probe/snapshot``, ``step/run`` and
``extractor/extract`` requests (possibly concurrently), ``$/cancelRequest``
notifications, and finally the ``shutdown`` request and ``exit`` notification.
The plugin may send ``session/claim`` and ``log`` notifications at any time.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import IO, Any, Final, TypeVar

from .claims import Claim, Effect, Outcome, as_claim_dict, claims_to_dicts, dumps
from .errors import CrucibleError

PROTOCOL_VERSION: Final = "1"
MAX_LINE_BYTES: Final = 16 * 1024 * 1024

# JSON-RPC 2.0 reserved codes plus the protocol's own.
PARSE_ERROR: Final = -32700
INVALID_REQUEST: Final = -32600
METHOD_NOT_FOUND: Final = -32601
INVALID_PARAMS: Final = -32602
INTERNAL_ERROR: Final = -32603
REQUEST_CANCELLED: Final = -32800
# Plugin-defined range (-32000..-32099).
UNSUPPORTED_PROTOCOL: Final = -32001
NOT_INITIALIZED: Final = -32002

LOG_LEVELS: Final = frozenset({"debug", "info", "warn", "error"})
SESSION_STATUSES: Final = frozenset({"completed", "failed"})

Handler = Callable[["Call"], Any]
H = TypeVar("H", bound=Callable[..., Any])


class RpcError(CrucibleError):
    """An error that is reported to the host as a JSON-RPC error object."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data = data

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            out["data"] = self.data
        return out


class PluginError(RpcError):
    """A plugin-defined failure. ``code`` must be within -32000..-32099."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        if not -32099 <= code <= -32000:
            raise ValueError(f"plugin-defined error codes are -32000..-32099, got {code}")
        super().__init__(code, message, data)


class InvalidParams(RpcError):
    """Raise from a handler when ``params`` are unusable (code -32602)."""

    def __init__(self, message: str, data: Any = None) -> None:
        super().__init__(INVALID_PARAMS, message, data)


class RequestCancelled(RpcError):
    """The host cancelled the request (code -32800)."""

    def __init__(self, message: str = "request cancelled") -> None:
        super().__init__(REQUEST_CANCELLED, message)


@dataclass(frozen=True, slots=True)
class SessionResult:
    """Result of ``target/runSession``."""

    status: str = "completed"
    output: Any = None
    exit_code: int | None = None

    def to_dict(self) -> dict[str, Any]:
        if self.status not in SESSION_STATUSES:
            raise ValueError(f"session status must be 'completed' or 'failed', got {self.status!r}")
        out: dict[str, Any] = {"status": self.status, "output": self.output}
        if self.exit_code is not None:
            out["exitCode"] = self.exit_code
        return out


@dataclass(frozen=True, slots=True)
class InitializeParams:
    protocol: str
    crucible: str
    plugin: str
    config: Mapping[str, Any] = field(default_factory=dict)


class Call:
    """One in-flight request, handed to the handler."""

    __slots__ = ("_server", "cancelled", "id", "method", "params")

    def __init__(
        self, server: Plugin, request_id: int | str, method: str, params: dict[str, Any]
    ) -> None:
        self._server = server
        self.id = request_id
        self.method = method
        self.params = params
        self.cancelled = threading.Event()

    @property
    def config(self) -> Mapping[str, Any]:
        """The configuration this request was made with.

        The host sends per-use configuration in ``params.config`` of
        ``target/prepare``, ``probe/snapshot``, ``step/run`` and
        ``extractor/extract`` (the ``config`` block of the target, probe,
        step or claims source in the environment or scenario, templates
        expanded). ``target/runSession`` carries none: the target's
        configuration arrives once per trial in ``target/prepare``, so for a
        session this is the configuration its trial was prepared with.

        The ``initialize`` configuration is a different thing (the host
        sends an empty object); it stays available as
        ``Plugin.initialize_params.config``.
        """
        raw = self.params.get("config")
        if raw is not None:
            if not isinstance(raw, dict):
                raise InvalidParams("params.config must be an object")
            return raw
        if self.method == "target/runSession":
            return self._server.prepared_config(self.trial)
        return {}

    @property
    def trial(self) -> Mapping[str, Any] | None:
        """The trial context (run, scenario, index, attempt, seed, mode,
        vars): ``params.trial``, or ``params.session.trial`` for
        ``target/runSession``. None when the host sent none."""
        trial = self.params.get("trial")
        if trial is None:
            session = self.params.get("session")
            if isinstance(session, dict):
                trial = session.get("trial")
        return trial if isinstance(trial, dict) else None

    @property
    def session_key(self) -> str | None:
        """The session key in ``params.session``, whether it is a string or an object."""
        session = self.params.get("session")
        if isinstance(session, str):
            return session
        if isinstance(session, dict):
            key = session.get("key")
            return key if isinstance(key, str) else None
        return None

    @property
    def session_ref(self) -> str | None:
        """The identifier to echo in ``session/claim``: the session's unique
        ``id`` when the host sent one, else its key.

        Concurrent trials run sessions with the same key (``booker#0``), so
        the host attributes a claim by the unique id; a bare key is accepted
        only while a single session with that key is running.
        """
        session = self.params.get("session")
        if isinstance(session, dict):
            sid = session.get("id")
            if isinstance(sid, str) and sid:
                return sid
        return self.session_key

    def raise_if_cancelled(self) -> None:
        if self.cancelled.is_set():
            raise RequestCancelled

    def claim(
        self,
        outcome: Outcome,
        summary: str | None = None,
        effects: Iterable[Effect] = (),
        data: Mapping[str, Any] | None = None,
        final: bool = False,
    ) -> None:
        """Report a claim for this request's session as a ``session/claim`` notification."""
        ref = self.session_ref
        if ref is None:
            raise InvalidParams("params.session does not identify a session; cannot report a claim")
        self._server.notify_claim(
            ref,
            Claim(outcome=outcome, summary=summary, effects=tuple(effects), data=data, final=final),
        )

    def log(self, level: str, message: str) -> None:
        self._server.log(level, message)


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not valid JSON")


class Plugin:
    """The plugin server. Register handlers with the decorators, then ``run()``."""

    def __init__(
        self,
        name: str,
        *,
        max_line_bytes: int = MAX_LINE_BYTES,
        exit_grace: float = 5.0,
    ) -> None:
        if max_line_bytes < 1:
            raise ValueError("max_line_bytes must be positive")
        self.name = name
        self._max_line = max_line_bytes
        self._exit_grace = exit_grace
        self._handlers: dict[str, Handler] = {}
        self._capabilities: list[str] = []
        self._initializer: Callable[[InitializeParams], None] | None = None
        self.initialize_params: InitializeParams | None = None

        self._state = "new"  # new -> ready -> shutdown
        self._write_lock = threading.Lock()
        self._writer: IO[bytes] | None = None
        self._broken = False
        self._inflight: dict[int | str, Call] = {}
        self._threads: set[threading.Thread] = set()
        self._state_lock = threading.Lock()
        # target/prepare configuration per trial attempt, for the sessions of
        # that trial. The host gives no end-of-trial signal, so entries live
        # as long as the process, which the host starts once per run: one
        # small mapping per trial attempt of the run.
        self._prepared: dict[tuple[str, str, int, int], Mapping[str, Any]] = {}

    # Registration -------------------------------------------------------

    def _register(self, method: str, capability: str | None, handler: Handler) -> None:
        if method in self._handlers:
            raise ValueError(f"a handler for {method} is already registered")
        self._handlers[method] = handler
        if capability and capability not in self._capabilities:
            self._capabilities.append(capability)

    def initializer(
        self, fn: Callable[[InitializeParams], None]
    ) -> Callable[[InitializeParams], None]:
        """Run ``fn`` when ``initialize`` arrives, before the plugin reports ready.
        Raise :class:`PluginError` to refuse the configuration."""
        if self._initializer is not None:
            raise ValueError("an initializer is already registered")
        self._initializer = fn
        return fn

    def target(self, fn: H) -> H:
        """Register ``target/runSession``. ``fn(call)`` returns a
        :class:`SessionResult` (or the equivalent mapping)."""

        def handle(call: Call) -> Any:
            res = fn(call)
            if isinstance(res, SessionResult):
                return res.to_dict()
            if isinstance(res, Mapping):
                return dict(res)
            raise TypeError(
                f"target handler must return SessionResult or a mapping, got {type(res).__name__}"
            )

        self._register("target/runSession", "target", handle)
        return fn

    def prepare(self, fn: H) -> H:
        """Optionally register ``target/prepare``; without it the request is
        acknowledged. Either way its ``config`` is kept and is what
        ``Call.config`` returns in the trial's ``target/runSession`` calls."""

        def handle(call: Call) -> Any:
            res = fn(call)
            return {} if res is None else dict(res)

        self._register("target/prepare", None, handle)
        return fn

    def probe(self, fn: H) -> H:
        """Register ``probe/snapshot``. ``fn(call)`` returns a list of row mappings."""

        def handle(call: Call) -> Any:
            rows = fn(call)
            if isinstance(rows, str | bytes | Mapping) or not isinstance(rows, Sequence):
                raise TypeError("probe handler must return a list of row mappings")
            if not all(isinstance(r, Mapping) for r in rows):
                raise TypeError("probe rows must be mappings")
            return {"rows": [dict(r) for r in rows]}

        self._register("probe/snapshot", "probe", handle)
        return fn

    def step(self, fn: H) -> H:
        """Register ``step/run``. ``fn(call)`` returns None; raise to fail the step."""

        def handle(call: Call) -> Any:
            res = fn(call)
            return {} if res is None else dict(res)

        self._register("step/run", "step", handle)
        return fn

    def extractor(self, fn: H) -> H:
        """Register ``extractor/extract``. ``fn(call)`` returns claims."""

        def handle(call: Call) -> Any:
            res = fn(call)
            if isinstance(res, str | bytes | Mapping) or not isinstance(res, Iterable):
                raise TypeError("extractor handler must return an iterable of claims")
            return {"claims": claims_to_dicts(res)}

        self._register("extractor/extract", "extractor", handle)
        return fn

    @property
    def capabilities(self) -> list[str]:
        return list(self._capabilities)

    # Per-trial target configuration ---------------------------------------

    @staticmethod
    def _trial_key(trial: Any) -> tuple[str, str, int, int] | None:
        """Identify a trial attempt. Several trials of a run, and several
        attempts of one trial on a distributed worker, share this process."""
        if not isinstance(trial, dict):
            return None
        run, scenario = trial.get("run"), trial.get("scenario")
        index, attempt = trial.get("index"), trial.get("attempt", 0)
        if not isinstance(run, str) or not isinstance(scenario, str):
            return None
        if isinstance(index, bool) or not isinstance(index, int):
            return None
        if isinstance(attempt, bool) or not isinstance(attempt, int):
            return None
        return run, scenario, index, attempt

    def _remember_prepared(self, trial: Any, config: Mapping[str, Any]) -> None:
        key = self._trial_key(trial)
        if key is not None:
            with self._state_lock:
                self._prepared[key] = config

    def prepared_config(self, trial: Any) -> Mapping[str, Any]:
        """The ``target/prepare`` configuration of ``trial`` (a trial context
        object), or an empty mapping when that trial was not prepared."""
        key = self._trial_key(trial)
        if key is None:
            return {}
        with self._state_lock:
            return self._prepared.get(key, {})

    # Outgoing messages --------------------------------------------------

    def _send(self, message: dict[str, Any]) -> None:
        line = dumps(message).encode("ascii") + b"\n"
        if len(line) - 1 > self._max_line:
            if "id" in message and "result" in message:
                err = RpcError(
                    INTERNAL_ERROR,
                    f"response exceeds the maximum line size of {self._max_line} bytes",
                )
                line = (
                    dumps({"jsonrpc": "2.0", "id": message["id"], "error": err.to_dict()}).encode(
                        "ascii"
                    )
                    + b"\n"
                )
            else:
                raise ValueError(f"message exceeds the maximum line size of {self._max_line} bytes")
        with self._write_lock:
            if self._broken or self._writer is None:
                return
            try:
                self._writer.write(line)
                self._writer.flush()
            except (BrokenPipeError, ValueError, OSError):
                # The host is gone; nothing can be reported to it any more.
                self._broken = True
                self._cancel_all()

    def _reply(self, request_id: int | str | None, result: Any) -> None:
        self._send({"jsonrpc": "2.0", "id": request_id, "result": result})

    def _reply_error(self, request_id: int | str | None, err: RpcError) -> None:
        self._send({"jsonrpc": "2.0", "id": request_id, "error": err.to_dict()})

    def notify(self, method: str, params: Mapping[str, Any]) -> None:
        """Send a notification to the host."""
        self._send({"jsonrpc": "2.0", "method": method, "params": dict(params)})

    def notify_claim(self, session: str, claim: Claim | Mapping[str, Any]) -> None:
        """Send ``session/claim`` for ``session``: the unique session id from
        ``target/runSession`` (``Call.session_ref``), or a session key such as
        ``booker#0`` when only one session with that key can be running."""
        self.notify("session/claim", {"session": session, "claim": as_claim_dict(claim)})

    def log(self, level: str, message: str) -> None:
        if level not in LOG_LEVELS:
            raise ValueError(f"log level must be one of {sorted(LOG_LEVELS)}, got {level!r}")
        self.notify("log", {"level": level, "message": message})

    # Serving ------------------------------------------------------------

    def serve(self, reader: IO[bytes], writer: IO[bytes]) -> int:
        """Serve the protocol on the given binary streams until ``exit`` or EOF.

        Returns the process exit code: 0 after an orderly ``shutdown`` + ``exit``,
        1 otherwise (``exit`` without ``shutdown``, or the host closed the stream).
        """
        global _active
        with _active_lock:
            if _active is not None:
                raise RuntimeError("another plugin server is already serving in this process")
            _active = self
        self._writer = writer
        try:
            self._loop(reader)
        finally:
            self._cancel_all()
            deadline = time.monotonic() + self._exit_grace
            for t in list(self._threads):
                t.join(max(0.0, deadline - time.monotonic()))
            with self._write_lock:
                self._writer = None
            with _active_lock:
                _active = None
        return 0 if self._state == "shutdown" else 1

    def run(self) -> int:
        """Serve on the process's standard streams.

        Standard output is reserved for protocol messages: file descriptor 1 is
        duplicated for the protocol and then pointed at standard error, so a
        stray ``print`` in a handler or a library cannot corrupt the framing.
        """
        out_fd = os.dup(1)
        sys.stdout.flush()
        os.dup2(2, 1)
        with os.fdopen(out_fd, "wb") as writer:
            return self.serve(sys.stdin.buffer, writer)

    def _read_line(self, reader: IO[bytes]) -> tuple[bytes | None, bool]:
        """Return (line, too_long). A line over the limit is discarded to its end."""
        raw = reader.readline(self._max_line + 2)
        if not raw:
            return None, False
        too_long = False
        if not raw.endswith(b"\n") and len(raw) >= self._max_line + 2:
            too_long = True
            while True:
                chunk = reader.readline(65536)
                if not chunk or chunk.endswith(b"\n"):
                    break
        content = raw.rstrip(b"\n").removesuffix(b"\r")
        if len(content) > self._max_line:
            too_long = True
        return content, too_long

    def _loop(self, reader: IO[bytes]) -> None:
        while True:
            line, too_long = self._read_line(reader)
            if line is None:
                return
            if too_long:
                self._reply_error(
                    None,
                    RpcError(
                        INVALID_REQUEST, f"line exceeds the maximum of {self._max_line} bytes"
                    ),
                )
                continue
            if not line.strip():
                continue
            if self._handle_line(line):
                return

    def _parse(self, line: bytes) -> Any:
        try:
            return json.loads(line.decode("utf-8"), parse_constant=_no_constant)
        except UnicodeDecodeError as exc:
            raise RpcError(PARSE_ERROR, f"message is not valid UTF-8: {exc.reason}") from None
        except RecursionError:
            raise RpcError(PARSE_ERROR, "message is nested too deeply") from None
        except ValueError as exc:
            raise RpcError(PARSE_ERROR, f"message is not valid JSON: {exc}") from None

    def _handle_line(self, line: bytes) -> bool:
        """Process one message. Returns True when the loop should stop."""
        try:
            msg = self._parse(line)
        except RpcError as err:
            self._reply_error(None, err)
            return False
        if not isinstance(msg, dict):
            self._reply_error(None, RpcError(INVALID_REQUEST, "message must be a JSON object"))
            return False
        method = msg.get("method")
        has_id = "id" in msg
        request_id = msg.get("id")
        if msg.get("jsonrpc") != "2.0" or not isinstance(method, str):
            self._reply_error(
                request_id
                if isinstance(request_id, int | str) and not isinstance(request_id, bool)
                else None,
                RpcError(INVALID_REQUEST, 'message must have jsonrpc "2.0" and a string method'),
            )
            return False
        params = msg.get("params")
        if not has_id:
            return self._handle_notification(method, params)
        if isinstance(request_id, bool) or not isinstance(request_id, int | str):
            self._reply_error(
                None, RpcError(INVALID_REQUEST, "request id must be an integer or a string")
            )
            return False
        if params is None:
            params = {}
        if not isinstance(params, dict):
            self._reply_error(request_id, InvalidParams("params must be an object"))
            return False
        self._handle_request(request_id, method, params)
        return False

    def _handle_notification(self, method: str, params: Any) -> bool:
        if method == "exit":
            return True
        if method == "$/cancelRequest" and isinstance(params, dict):
            rid = params.get("id")
            with self._state_lock:
                call = (
                    self._inflight.get(rid)
                    if isinstance(rid, int | str) and not isinstance(rid, bool)
                    else None
                )
            if call is not None:
                call.cancelled.set()
        # Unknown notifications are ignored, as JSON-RPC requires: no response exists for them.
        return False

    def _handle_request(self, rid: int | str, method: str, params: dict[str, Any]) -> None:
        if method == "initialize":
            self._initialize(rid, params)
            return
        if method == "shutdown":
            if self._state == "new":
                self._reply_error(rid, RpcError(NOT_INITIALIZED, "shutdown before initialize"))
                return
            self._state = "shutdown"
            self._reply(rid, None)
            return
        if self._state == "new":
            self._reply_error(rid, RpcError(NOT_INITIALIZED, "initialize has not been received"))
            return
        if self._state == "shutdown":
            self._reply_error(rid, RpcError(INVALID_REQUEST, "plugin is shutting down"))
            return
        if method == "target/prepare":
            config = params.get("config")
            if config is not None and not isinstance(config, dict):
                self._reply_error(rid, InvalidParams("params.config must be an object"))
                return
            # Recorded before the response is sent, so it is in place when the
            # host, which waits for that response, starts the trial's sessions.
            self._remember_prepared(params.get("trial"), config or {})
        handler = self._handlers.get(method)
        if handler is None and method == "target/prepare" and "target/runSession" in self._handlers:
            # Preparing a trial needs no work unless the plugin says so.
            self._reply(rid, {})
            return
        if handler is None:
            self._reply_error(
                rid,
                RpcError(METHOD_NOT_FOUND, f"method {method!r} is not supported by this plugin"),
            )
            return
        call = Call(self, rid, method, params)
        with self._state_lock:
            if rid in self._inflight:
                duplicate = True
            else:
                duplicate = False
                self._inflight[rid] = call
        if duplicate:
            self._reply_error(
                rid, RpcError(INVALID_REQUEST, f"request id {rid!r} is already in flight")
            )
            return
        thread = threading.Thread(
            target=self._run_handler, args=(handler, call), daemon=True, name=f"rpc-{rid}"
        )
        with self._state_lock:
            self._threads.add(thread)
        thread.start()

    def _initialize(self, rid: int | str, params: dict[str, Any]) -> None:
        if self._state != "new":
            self._reply_error(rid, RpcError(INVALID_REQUEST, "initialize was already received"))
            return
        proto = params.get("protocol")
        if proto != PROTOCOL_VERSION:
            self._reply_error(
                rid,
                RpcError(
                    UNSUPPORTED_PROTOCOL,
                    f"protocol {proto!r} is not supported "
                    f"(this plugin speaks {PROTOCOL_VERSION!r})",
                ),
            )
            return
        config = params.get("config") or {}
        if not isinstance(config, dict):
            self._reply_error(rid, InvalidParams("config must be an object"))
            return
        init = InitializeParams(
            protocol=proto,
            crucible=str(params.get("crucible", "")),
            plugin=str(params.get("plugin", self.name)),
            config=config,
        )
        try:
            if self._initializer is not None:
                self._initializer(init)
        except RpcError as err:
            self._reply_error(rid, err)
            return
        except Exception as exc:
            traceback.print_exc(file=sys.stderr)
            self._reply_error(
                rid, RpcError(INTERNAL_ERROR, f"initializer failed: {type(exc).__name__}: {exc}")
            )
            return
        self.initialize_params = init
        self._state = "ready"
        self._reply(rid, {"protocol": PROTOCOL_VERSION, "capabilities": self.capabilities})

    def _run_handler(self, handler: Handler, call: Call) -> None:
        try:
            result = handler(call)
            # Serialise here so an unserialisable result becomes an error response
            # for this request rather than an exception in the writer.
            dumps(result)
            self._reply(call.id, result)
        except RpcError as err:
            self._reply_error(call.id, err)
        except Exception as exc:
            traceback.print_exc(file=sys.stderr)
            self._reply_error(call.id, RpcError(INTERNAL_ERROR, f"{type(exc).__name__}: {exc}"))
        finally:
            with self._state_lock:
                self._inflight.pop(call.id, None)
                self._threads.discard(threading.current_thread())

    def _cancel_all(self) -> None:
        with self._state_lock:
            calls = list(self._inflight.values())
        for c in calls:
            c.cancelled.set()


_active_lock = threading.Lock()
_active: Plugin | None = None


def notify_claim(session: str, claim: Claim | Mapping[str, Any]) -> None:
    """Send ``session/claim`` through the plugin server running in this process."""
    with _active_lock:
        server = _active
    if server is None:
        raise CrucibleError("notify_claim called with no plugin server running")
    server.notify_claim(session, claim)
