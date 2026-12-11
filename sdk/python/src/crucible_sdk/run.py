"""The run context an agent receives from Crucible, and its output channel."""

from __future__ import annotations

import contextlib
import json
import os
import sys
import tempfile
import threading
from collections.abc import Mapping
from datetime import datetime
from typing import IO, Any, Final

from .claims import ENV_PROTOCOL, dumps
from .errors import ProtocolError

PROTOCOL_VERSION: Final = "1"

ENV_RUN_ID: Final = "CRUCIBLE_RUN_ID"
ENV_SCENARIO: Final = "CRUCIBLE_SCENARIO"
ENV_TRIAL: Final = "CRUCIBLE_TRIAL"
ENV_SESSION: Final = "CRUCIBLE_SESSION"
ENV_SESSION_NAME: Final = "CRUCIBLE_SESSION_NAME"
ENV_SESSION_REPLICA: Final = "CRUCIBLE_SESSION_REPLICA"
ENV_SEED: Final = "CRUCIBLE_SEED"
ENV_NOW: Final = "CRUCIBLE_NOW"
ENV_DEADLINE: Final = "CRUCIBLE_DEADLINE"
ENV_UPSTREAMS: Final = "CRUCIBLE_UPSTREAMS"
ENV_CLAIMS_FILE: Final = "CRUCIBLE_CLAIMS_FILE"
ENV_OUTPUT_FILE: Final = "CRUCIBLE_OUTPUT_FILE"
ENV_TRACEPARENT: Final = "TRACEPARENT"


def _parse_int(name: str, raw: str, *, base: int = 10) -> int:
    try:
        return int(raw, base)
    except ValueError:
        raise ProtocolError(f"{name} must be an integer, got {raw!r}") from None


def _parse_time(name: str, raw: str) -> datetime:
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        raise ProtocolError(f"{name} must be an RFC 3339 timestamp, got {raw!r}") from None


def _parse_seed(name: str, raw: str) -> int:
    text = raw.strip().lower()
    if text.startswith("0x"):
        return _parse_int(name, text, base=16)
    return _parse_int(name, text)


class RunContext:
    """What Crucible tells an agent about the session it is running.

    Every attribute is ``None`` (and ``upstreams`` empty) when the process is
    not running under Crucible, ``is_active`` being False. ``input`` is read
    from standard input on first access and cached.
    """

    __slots__ = (
        "_input",
        "_input_loaded",
        "_input_source",
        "_lock",
        "claims_file",
        "deadline",
        "is_active",
        "now",
        "output_file",
        "protocol",
        "run_id",
        "scenario",
        "seed",
        "session_key",
        "session_name",
        "session_replica",
        "traceparent",
        "trial",
        "upstreams",
    )

    def __init__(
        self,
        *,
        protocol: str | None = None,
        run_id: str | None = None,
        scenario: str | None = None,
        trial: int | None = None,
        session_key: str | None = None,
        session_name: str | None = None,
        session_replica: int | None = None,
        seed: int | None = None,
        now: datetime | None = None,
        deadline: datetime | None = None,
        upstreams: Mapping[str, str] | None = None,
        traceparent: str | None = None,
        claims_file: str | None = None,
        output_file: str | None = None,
        input: Any = None,
        input_loaded: bool = False,
        input_source: IO[str] | None = None,
    ) -> None:
        self.protocol = protocol
        self.is_active = protocol is not None
        self.run_id = run_id
        self.scenario = scenario
        self.trial = trial
        self.session_key = session_key
        self.session_name = session_name
        self.session_replica = session_replica
        self.seed = seed
        self.now = now
        self.deadline = deadline
        self.upstreams: Mapping[str, str] = dict(upstreams or {})
        self.traceparent = traceparent
        self.claims_file = claims_file
        self.output_file = output_file
        self._input = input
        self._input_loaded = input_loaded
        self._input_source = input_source
        self._lock = threading.Lock()

    @classmethod
    def from_environ(
        cls, environ: Mapping[str, str] | None = None, stdin: IO[str] | None = None
    ) -> RunContext:
        """Build a context from CRUCIBLE_* variables. Nothing is read from
        ``stdin`` until ``input`` is accessed."""
        env = os.environ if environ is None else environ
        protocol = env.get(ENV_PROTOCOL) or None
        if protocol is None:
            return cls(input_loaded=True)
        if protocol != PROTOCOL_VERSION:
            raise ProtocolError(
                f"{ENV_PROTOCOL}={protocol!r} is not supported "
                f"(this SDK speaks {PROTOCOL_VERSION!r})"
            )
        upstreams: dict[str, str] = {}
        if raw := env.get(ENV_UPSTREAMS):
            try:
                parsed = json.loads(raw)
            except ValueError as exc:
                raise ProtocolError(f"{ENV_UPSTREAMS} is not valid JSON: {exc}") from None
            if not isinstance(parsed, dict) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()
            ):
                raise ProtocolError(f"{ENV_UPSTREAMS} must be a JSON object of strings")
            upstreams = parsed

        def opt(name: str) -> str | None:
            return env.get(name) or None

        trial = opt(ENV_TRIAL)
        replica = opt(ENV_SESSION_REPLICA)
        seed = opt(ENV_SEED)
        now = opt(ENV_NOW)
        deadline = opt(ENV_DEADLINE)
        return cls(
            protocol=protocol,
            run_id=opt(ENV_RUN_ID),
            scenario=opt(ENV_SCENARIO),
            trial=_parse_int(ENV_TRIAL, trial) if trial else None,
            session_key=opt(ENV_SESSION),
            session_name=opt(ENV_SESSION_NAME),
            session_replica=_parse_int(ENV_SESSION_REPLICA, replica) if replica else None,
            seed=_parse_seed(ENV_SEED, seed) if seed else None,
            now=_parse_time(ENV_NOW, now) if now else None,
            deadline=_parse_time(ENV_DEADLINE, deadline) if deadline else None,
            upstreams=upstreams,
            traceparent=opt(ENV_TRACEPARENT),
            claims_file=opt(ENV_CLAIMS_FILE),
            output_file=opt(ENV_OUTPUT_FILE),
            input_source=stdin,
        )

    @classmethod
    def from_envelope(cls, crucible: Mapping[str, Any], input: Any) -> RunContext:
        """Build a context from the ``crucible`` object of an HTTP-target
        request. The input is already in hand, so nothing is read lazily."""
        protocol = crucible.get("protocol")
        if protocol != PROTOCOL_VERSION:
            raise ProtocolError(
                f"envelope protocol {protocol!r} is not supported "
                f"(this SDK speaks {PROTOCOL_VERSION!r})"
            )
        session = crucible.get("session") or {}
        if not isinstance(session, Mapping):
            raise ProtocolError("envelope field 'session' must be an object")
        upstreams = crucible.get("upstreams") or {}
        if not isinstance(upstreams, Mapping) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in upstreams.items()
        ):
            raise ProtocolError("envelope field 'upstreams' must be an object of strings")

        def text(m: Mapping[str, Any], key: str) -> str | None:
            v = m.get(key)
            if v is None:
                return None
            if not isinstance(v, str):
                raise ProtocolError(f"envelope field {key!r} must be a string")
            return v

        def integer(m: Mapping[str, Any], key: str) -> int | None:
            v = m.get(key)
            if v is None:
                return None
            if isinstance(v, bool) or not isinstance(v, int):
                raise ProtocolError(f"envelope field {key!r} must be an integer")
            return v

        seed_raw = crucible.get("seed")
        now = text(crucible, "now")
        deadline = text(crucible, "deadline")
        if seed_raw is not None and not isinstance(seed_raw, str | int):
            raise ProtocolError("envelope field 'seed' must be a string or integer")
        return cls(
            protocol=protocol,
            run_id=text(crucible, "run"),
            scenario=text(crucible, "scenario"),
            trial=integer(crucible, "trial"),
            session_key=text(session, "key"),
            session_name=text(session, "name"),
            session_replica=integer(session, "replica"),
            seed=(
                seed_raw
                if isinstance(seed_raw, int)
                else _parse_seed("envelope field 'seed'", seed_raw)
                if seed_raw is not None
                else None
            ),
            now=_parse_time("envelope field 'now'", now) if now else None,
            deadline=_parse_time("envelope field 'deadline'", deadline) if deadline else None,
            upstreams=upstreams,
            traceparent=text(crucible, "traceparent"),
            input=input,
            input_loaded=True,
        )

    @property
    def input(self) -> Any:
        """The session input JSON, read from standard input on first use.

        None when the process is not running under Crucible: an inactive
        context never touches standard input. Use :func:`read_input` to read
        input outside Crucible.
        """
        with self._lock:
            if not self._input_loaded:
                self._input = read_input(self._input_source)
                self._input_loaded = True
            return self._input

    def upstream(self, name: str) -> str:
        """Base URL of a declared upstream, or a KeyError naming the choices."""
        try:
            return self.upstreams[name]
        except KeyError:
            known = ", ".join(sorted(self.upstreams)) or "none"
            raise KeyError(
                f"upstream {name!r} is not declared for this session (declared: {known})"
            ) from None

    def __repr__(self) -> str:
        if not self.is_active:
            return "RunContext(inactive)"
        return (
            f"RunContext(run={self.run_id!r}, scenario={self.scenario!r}, "
            f"session={self.session_key!r})"
        )


def read_input(stream: IO[str] | None = None) -> Any:
    """Parse one JSON document from ``stream`` (default: standard input).

    Returns None for an empty stream; raises ProtocolError for malformed JSON.
    """
    src = sys.stdin if stream is None else stream
    text = src.read()
    if not text.strip():
        return None
    try:
        return json.loads(text)
    except ValueError as exc:
        raise ProtocolError(f"session input is not valid JSON: {exc}") from None


_default_lock = threading.Lock()
_default: RunContext | None = None


def context(*, refresh: bool = False) -> RunContext:
    """The context of the current process, built from the environment on
    first use and cached. ``refresh=True`` rebuilds it."""
    global _default
    with _default_lock:
        if _default is None or refresh:
            _default = RunContext.from_environ()
        return _default


def output(obj: Any) -> bool:
    """Write the session output as JSON to ``CRUCIBLE_OUTPUT_FILE``.

    The file is written atomically (temporary file in the same directory,
    fsync, rename) so the host never reads a partial document. Returns False
    when not running under Crucible; callers print to standard output then,
    which is where the host looks when no output file was written.
    """
    text = dumps(obj)
    if not os.environ.get(ENV_PROTOCOL):
        return False
    path = os.environ.get(ENV_OUTPUT_FILE)
    if not path:
        raise ProtocolError(
            f"{ENV_PROTOCOL} is set but {ENV_OUTPUT_FILE} is not; cannot write output"
        )
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(prefix=".crucible-output-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="ascii") as fh:
            fh.write(text)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise
    return True
