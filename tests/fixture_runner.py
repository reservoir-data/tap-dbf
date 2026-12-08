"""Singer tap test classes whose config comes from a pytest fixture.

The SDK's `get_tap_test_class` takes the tap config as a plain dict at import
time, which rules out values that only exist while the tests run, such as the
URL of a container started by a fixture.

`get_tap_test_class_from_fixture` keeps the SDK's test suites and swaps only the
class-scoped `runner` fixture: the tap is configured from the named fixture
instead of the static dict, then synced once for the whole test class.

Copyright 2026 Edgar Ramírez-Mondragón.
"""

from __future__ import annotations

import typing as t

import pytest
from singer_sdk.testing import TapTestRunner, get_tap_test_class

if t.TYPE_CHECKING:
    from singer_sdk import Tap
    from singer_sdk.testing import SuiteConfig
    from singer_sdk.testing.factory import BaseTestClass


def get_tap_test_class_from_fixture(
    tap_class: type[Tap],
    *,
    config_fixture: str,
    discovery_config: dict[str, t.Any],
    suite_config: SuiteConfig | None = None,
    **kwargs: t.Any,
) -> type[BaseTestClass]:
    """Get a tap test class configured by a pytest fixture.

    Args:
        tap_class: The tap to test.
        config_fixture: Name of a fixture returning the tap config dict. It may
            use any scope at least as broad as `class`.
        discovery_config: Config used only at collection time, to discover the
            streams that the stream and attribute tests are parametrized over.
            It must be enough to build the tap but is never used to sync.
        suite_config: Suite config passed to the SDK tests.
        **kwargs: Passed on to `get_tap_test_class`.

    Returns:
        A test class usable by pytest.
    """
    # Typed as `Any`: the class is built at runtime, so type checkers can't see it.
    base: t.Any = get_tap_test_class(
        tap_class,
        config=discovery_config,
        suite_config=suite_config,
        **kwargs,
    )

    class FixtureTapTestClass(base):  # type: ignore[misc]
        """Tap test class that builds its runner from a config fixture."""

        @pytest.fixture(scope="class")
        @classmethod
        def runner(cls, request: pytest.FixtureRequest) -> TapTestRunner:
            config = request.getfixturevalue(config_fixture)
            test_runner = TapTestRunner(
                tap_class=tap_class,
                config=config,
                suite_config=suite_config,
                # The fixture is the source of truth; ignore TAP_* env vars.
                parse_env_config=False,
            )
            test_runner.sync_all()
            return test_runner

    return FixtureTapTestClass
