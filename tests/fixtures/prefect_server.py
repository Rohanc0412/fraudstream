"""A Prefect server for tests of the flows, without anything from `make up`."""

from collections.abc import Iterator

import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="module")
def prefect_server() -> Iterator[None]:
    """A Prefect server with a temporary database, so runs stay out of the developer's own."""
    with prefect_test_harness():
        yield
