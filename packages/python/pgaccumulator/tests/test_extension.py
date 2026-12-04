"""Tests for the PostgreSQL extension ``pg_accumulator`` client.

Run only when a DB with the extension installed is available
(``PGACCUMULATOR_EXT_TEST_DB``, locally — the ``pgacc16-test`` container).
Each test runs in a transaction that is rolled back (DDL is transactional
in PG, so ``register_create`` leaves no traces).
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    create_async_engine,
)

from pgaccumulator import RegisterSpec
from pgaccumulator.extension import (
    balance,
    balance_rows,
    ensure_extension,
    extension_ensure_register,
    movements,
    turnover,
)

EXT_TEST_DB_URL = os.getenv(
    "PGACCUMULATOR_EXT_TEST_DB",
    "postgresql+asyncpg://acc:acc_password@localhost:5444/acc_test",
)

SPEC = RegisterSpec(
    name="ext_test_goods",
    kind="balance",
    dimensions=(("goods_id", "int"), ("warehouse_id", "int")),
    resources=(("quantity", "numeric(18,4)"), ("amount", "numeric(18,2)")),
)


@pytest.fixture(scope="module")
async def ext_engine() -> AsyncEngine:
    eng = create_async_engine(EXT_TEST_DB_URL)
    try:
        async with eng.connect() as c:
            installed = await c.scalar(
                text("SELECT count(*) FROM pg_extension WHERE extname='pg_accumulator'")
            )
        if not installed:
            pytest.skip("extension pg_accumulator is missing in the test DB")
    except Exception:  # noqa: BLE001 — unavailable DB = skip, not fail
        pytest.skip("no access to the DB with the extension (PGACCUMULATOR_EXT_TEST_DB)")
    yield eng
    await eng.dispose()


@pytest.fixture
async def conn(ext_engine: AsyncEngine) -> AsyncConnection:
    async with ext_engine.connect() as connection, connection.begin():
        yield connection
        await connection.rollback()


async def _post(
    conn: AsyncConnection, recorder: str, *, period: str = "2026-11-21T10:00:00Z", **extra
) -> int:
    """The same wire call that AccumulatorClient sends."""
    movement = {
        "recorder": recorder,
        "period": period,
        "goods_id": 1,
        "warehouse_id": 7,
        **extra,
    }
    result = await conn.execute(
        text("SELECT accum.register_post(:reg, :data)"),
        {"reg": SPEC.name, "data": json.dumps([movement], default=str)},
    )
    return result.scalar()


async def test_ensure_extension_idempotent(conn: AsyncConnection) -> None:
    await ensure_extension(conn)  # already installed — no errors
    await ensure_extension(conn)


async def test_ensure_register_creates_once(conn: AsyncConnection) -> None:
    assert await extension_ensure_register(conn, SPEC) is True
    assert await extension_ensure_register(conn, SPEC) is False


async def test_post_balance_unpost_repost(conn: AsyncConnection) -> None:
    await extension_ensure_register(conn, SPEC)

    assert await _post(conn, "GR-000001", quantity="10", amount="1000.00") == 1
    assert (
        await _post(
            conn, "GS-000001", period="2026-11-21T11:00:00Z",
            quantity="-3", amount="-300.00",
        )
        == 1
    )

    current = await balance(conn, SPEC.name)
    assert current == {"quantity": Decimal("7.0000"), "amount": Decimal("700.00")}

    # Historical balance: before the expense was posted
    as_of = await balance(
        conn, SPEC.name, at_date=datetime(2026, 11, 21, 10, 30, tzinfo=UTC)
    )
    assert as_of == {"quantity": Decimal("10.0000"), "amount": Decimal("1000.00")}

    # Filter by dimension (incomplete set → sum over the subset)
    filtered = await balance(conn, SPEC.name, dimensions={"goods_id": 1})
    assert filtered == {"quantity": Decimal("7.0000"), "amount": Decimal("700.00")}

    await conn.execute(
        text("SELECT accum.register_unpost(:reg, :recorder)"),
        {"reg": SPEC.name, "recorder": "GS-000001"},
    )
    assert await balance(conn, SPEC.name) == {
        "quantity": Decimal("10.0000"),
        "amount": Decimal("1000.00"),
    }

    await conn.execute(
        text("SELECT accum.register_repost(:reg, :recorder, :data)"),
        {
            "reg": SPEC.name,
            "recorder": "GS-000001",
            "data": json.dumps(
                [{
                    "recorder": "GS-000001",
                    "period": "2026-11-21T11:00:00Z",
                    "goods_id": 1,
                    "warehouse_id": 7,
                    "quantity": "-3",
                    "amount": "-300.00",
                }]
            ),
        },
    )
    assert await balance(conn, SPEC.name) == {
        "quantity": Decimal("7.0000"),
        "amount": Decimal("700.00"),
    }


async def test_balance_rows_from_cache(conn: AsyncConnection) -> None:
    await extension_ensure_register(conn, SPEC)
    await _post(conn, "GR-000001", quantity="10", amount="1000.00")
    await _post(conn, "GR-000002", quantity="5", amount="200.00")

    rows = await balance_rows(conn, SPEC)
    assert rows == [
        {"goods_id": 1, "warehouse_id": 7, "quantity": Decimal("15.0000"),
         "amount": Decimal("1200.00")}
    ]

    filtered = await balance_rows(conn, SPEC, filters={"warehouse_id": 99})
    assert filtered == []


async def test_turnover_group_by(conn: AsyncConnection) -> None:
    await extension_ensure_register(conn, SPEC)
    await _post(conn, "GR-000001", quantity="10", amount="1000.00")
    await _post(conn, "GS-000001", quantity="-3", amount="-300.00")

    rows = await turnover(
        conn,
        SPEC.name,
        from_date=datetime(2026, 11, 1, tzinfo=UTC),
        to_date=datetime(2026, 11, 30, tzinfo=UTC),
        group_by=["goods_id"],
    )
    assert rows == [
        {"goods_id": 1, "quantity": Decimal("7.0000"), "amount": Decimal("700.00")}
    ]


async def test_movements_listing(conn: AsyncConnection) -> None:
    await extension_ensure_register(conn, SPEC)
    await _post(conn, "GR-000001", quantity="10", amount="1000.00")

    rows = await movements(conn, SPEC.name, recorder="GR-000001")
    assert len(rows) == 1
    assert rows[0]["recorder"] == "GR-000001"
    assert rows[0]["goods_id"] == 1
    assert rows[0]["quantity"] == Decimal("10.0000")

    other = await movements(conn, SPEC.name, recorder="NOPE")
    assert other == []


async def test_unknown_register_raises(conn: AsyncConnection) -> None:
    with pytest.raises(DBAPIError):
        await balance(conn, "no_such_register")


async def test_register_name_validation() -> None:
    with pytest.raises(ValueError):
        await balance(None, "bad-name")  # type: ignore[arg-type]
