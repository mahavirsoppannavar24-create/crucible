from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
from crucible_sdk import run as sdk_run

_PREFIXES = ("CRUCIBLE_", "BOOKING_AGENT_", "ANTHROPIC_", "CALENDAR_")


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name in list(os.environ):
        if name.startswith(_PREFIXES):
            monkeypatch.delenv(name)
    sdk_run._default = None
    yield
    sdk_run._default = None
