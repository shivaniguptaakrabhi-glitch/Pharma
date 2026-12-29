"""Pytest fixtures for pharma-mcp-server-v2-py."""

import pytest


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"
