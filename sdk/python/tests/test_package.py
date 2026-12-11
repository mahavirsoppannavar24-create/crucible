import tomllib
from pathlib import Path

import crucible_sdk


def test_version_matches_project_metadata() -> None:
    pyproject = Path(__file__).resolve().parents[1] / "pyproject.toml"
    meta = tomllib.loads(pyproject.read_text())
    assert crucible_sdk.__version__ == meta["project"]["version"]
