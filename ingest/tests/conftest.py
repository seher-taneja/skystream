import pytest


@pytest.fixture
def anyio_backend() -> str:
    """Run async tests on asyncio only (anyio's pytest plugin would also try trio)."""
    return "asyncio"
