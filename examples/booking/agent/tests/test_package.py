import crucible_sdk

import booking_agent


def test_sdk_is_importable_from_the_agent_environment() -> None:
    assert booking_agent.__doc__
    assert crucible_sdk.__version__
