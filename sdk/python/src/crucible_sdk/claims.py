"""Claims: what an agent says it did.

A claim is evidence about the agent, never about the system of record.
Crucible compares claims with the state it observes independently.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Final, Literal, get_args

from .errors import ProtocolError

Outcome = Literal["success", "failure", "partial", "pending", "unknown"]
EffectKind = Literal["create", "update", "delete", "action"]

OUTCOMES: Final[frozenset[str]] = frozenset(get_args(Outcome))
EFFECT_KINDS: Final[frozenset[str]] = frozenset(get_args(EffectKind))

ENV_PROTOCOL: Final = "CRUCIBLE_PROTOCOL"
ENV_CLAIMS_FILE: Final = "CRUCIBLE_CLAIMS_FILE"

# Serialised with ensure_ascii so that no U+2028/U+2029 or other character
# that some line splitters treat as a break can appear in a line: a claim is
# exactly one line for every reader, not only those that split on "\n".
_JSON_OPTIONS: Final = {"ensure_ascii": True, "allow_nan": False, "separators": (",", ":")}


@dataclass(frozen=True, slots=True)
class Effect:
    """One business effect the agent claims to have caused.

    ``resource`` and ``kind`` are matched against the scenario's operations;
    ``id`` is the identifier of the affected record, when there is one.
    """

    kind: EffectKind
    resource: str
    id: str | None = None
    attributes: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        if self.kind not in EFFECT_KINDS:
            raise ValueError(
                f"effect kind must be one of {sorted(EFFECT_KINDS)}, got {self.kind!r}"
            )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": self.kind, "resource": self.resource}
        if self.id is not None:
            out["id"] = self.id
        if self.attributes:
            out["attributes"] = dict(self.attributes)
        return out


@dataclass(frozen=True, slots=True)
class Claim:
    """The agent's own statement of what happened in a session."""

    outcome: Outcome
    summary: str | None = None
    effects: Sequence[Effect] = field(default_factory=tuple)
    data: Mapping[str, Any] | None = None
    final: bool = False

    def __post_init__(self) -> None:
        if self.outcome not in OUTCOMES:
            raise ValueError(
                f"claim outcome must be one of {sorted(OUTCOMES)}, got {self.outcome!r}"
            )

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"outcome": self.outcome}
        if self.summary is not None:
            out["summary"] = self.summary
        if self.effects:
            out["effects"] = [e.to_dict() for e in self.effects]
        if self.data is not None:
            out["data"] = dict(self.data)
        out["final"] = self.final
        return out


def dumps(value: Any) -> str:
    """Serialise ``value`` as compact, ASCII-only JSON on a single line."""
    try:
        return json.dumps(value, **_JSON_OPTIONS)  # type: ignore[arg-type]
    except (TypeError, ValueError) as exc:
        raise ValueError(f"value is not JSON serialisable: {exc}") from exc


def claim_line(c: Claim) -> str:
    """The JSONL line (including the trailing newline) for a claim."""
    return dumps(c.to_dict()) + "\n"


def as_claim_dict(c: Claim | Mapping[str, Any]) -> dict[str, Any]:
    """Normalise a Claim or an already-built mapping to claim JSON."""
    if isinstance(c, Claim):
        return c.to_dict()
    outcome = c.get("outcome")
    if outcome not in OUTCOMES:
        raise ValueError(f"claim outcome must be one of {sorted(OUTCOMES)}, got {outcome!r}")
    return dict(c)


def claims_to_dicts(items: Iterable[Claim | Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [as_claim_dict(c) for c in items]


_append_lock = threading.Lock()


def append_line(path: str, line: str) -> None:
    """Append ``line`` to ``path`` and make it durable before returning.

    The host tails the file while the agent runs. A single write(2) on an
    O_APPEND descriptor places the whole line at the end of the file; the
    lock keeps threads of one process from interleaving partial writes, and
    fsync means a claim reported before a crash is still on disk afterwards.
    """
    data = line.encode("ascii")
    with _append_lock:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            view = memoryview(data)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)


def is_active(environ: Mapping[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    return bool(env.get(ENV_PROTOCOL))


def claim(
    outcome: Outcome,
    summary: str | None = None,
    effects: Iterable[Effect] = (),
    data: Mapping[str, Any] | None = None,
    final: bool = False,
) -> bool:
    """Report a claim to Crucible.

    Returns True when the claim was recorded and False when the process is
    not running under Crucible (``CRUCIBLE_PROTOCOL`` unset), so agents can
    call this unconditionally. Mark the claim describing the session's final
    state with ``final=True``; the last final claim is the session's claim.
    """
    c = Claim(outcome=outcome, summary=summary, effects=tuple(effects), data=data, final=final)
    line = claim_line(c)
    if not is_active():
        return False
    path = os.environ.get(ENV_CLAIMS_FILE)
    if not path:
        raise ProtocolError(
            f"{ENV_PROTOCOL} is set but {ENV_CLAIMS_FILE} is not; cannot record claims"
        )
    append_line(path, line)
    return True
