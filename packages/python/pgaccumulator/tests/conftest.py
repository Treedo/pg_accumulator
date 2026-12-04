"""pgaccumulator test fixtures — standalone, without FastAPI or the domain.

Separate DB (``pgaccumulator_test``): at session start the ``accum`` schema
is re-created from scratch via ``install()``. Each test runs in a transaction
that is rolled back (DDL in PostgreSQL is transactional).
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    create_async_engine,
)

from pgaccumulator import install

TEST_DB_URL = os.getenv(
    "PGACCUMULATOR_TEST_DB",
    "postgresql+asyncpg://postgres:postgres@localhost:5432/pgaccumulator_test",
)


@pytest.fixture(scope="session")
async def engine() -> AsyncIterator[AsyncEngine]:
    eng = create_async_engine(TEST_DB_URL)
    yield eng
    await eng.dispose()


@pytest.fixture(scope="session", autouse=True)
async def _installed_core(engine: AsyncEngine) -> None:
    """Clean accum schema with the core — once per session."""
    async with engine.begin() as conn:
        await conn.execute(text("DROP SCHEMA IF EXISTS accum CASCADE"))
        await install(conn)


@pytest.fixture
async def conn(engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
    """Transaction per test; everything (including DDL) is rolled back."""
    async with engine.connect() as connection, connection.begin():
        yield connection
        await connection.rollback()
