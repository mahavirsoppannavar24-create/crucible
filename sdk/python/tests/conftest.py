from __future__ import annotations

from collections.abc import Iterator

import pytest

from crucible_sdk import run as run_module

CRUCIBLE_VARS = (
    "CRUCIBLE_PROTOCOL",
    "CRUCIBLE_RUN_ID",
    "CRUCIBLE_SCENARIO",
    "CRUCIBLE_TRIAL",
    "CRUCIBLE_SESSION",
    "CRUCIBLE_SESSION_NAME",
    "CRUCIBLE_SESSION_REPLICA",
    "CRUCIBLE_SEED",
    "CRUCIBLE_NOW",
    "CRUCIBLE_DEADLINE",
    "CRUCIBLE_UPSTREAMS",
    "CRUCIBLE_CLAIMS_FILE",
    "CRUCIBLE_OUTPUT_FILE",
    "TRACEPARENT",
)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Every test starts outside Crucible with no cached context."""
    for name in CRUCIBLE_VARS:
        monkeypatch.delenv(name, raising=False)
    run_module._default = None
    yield
    run_module._default = None
