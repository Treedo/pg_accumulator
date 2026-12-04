"""Standalone tests of the pgaccumulator core: install → register → balance/turnover.

Without FastAPI, without solution domain code: just the package + PostgreSQL.
"""

from __future__ import annotations

import json

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from pgaccumulator import (
    RegisterSpec,
    balance_function_sql,
    ensure_functions,
    install,
    split_sql_statements,
    turnover_function_sql,
)

STOCK = RegisterSpec(
    name="pga_stock",
    kind="balance",
    dimensions=(("warehouse_id", "int"), ("stock", "jsonb")),
    resources=(("quantity", "numeric(18,4)"), ("amount", "numeric(18,2)")),
)


# ─────────────────────────── split_sql_statements ──────────────────────


def test_split_basic_statements() -> None:
    assert split_sql_statements("SELECT 1; SELECT 2;\nSELECT 3") == [
        "SELECT 1",
        "SELECT 2",
        "SELECT 3",
    ]


def test_split_ignores_semicolons_in_quotes_and_comments() -> None:
    sql = """
        -- comment with ';' at the end
        INSERT INTO t VALUES ('a;b', 'it''s;fine');
        SELECT ';';
    """
    assert split_sql_statements(sql) == [
        "INSERT INTO t VALUES ('a;b', 'it''s;fine')",
        "SELECT ';'",
    ]


def test_split_keeps_plpgsql_body_intact() -> None:
    sql = """
        CREATE FUNCTION f() RETURNS INT AS $$ BEGIN
            DELETE FROM t WHERE x = ';' AND y = $tag$; $tag$;
            RETURN 1;
        END; $$ LANGUAGE plpgsql;
        SELECT 2;
    """
    stmts = split_sql_statements(sql)
    assert len(stmts) == 2
    assert stmts[1] == "SELECT 2"
    assert "DELETE FROM t WHERE x = ';' AND y = $tag$; $tag$" in stmts[0]


def test_split_core_sql_is_11_statements() -> None:
    """core.sql: schema, 2 tables, 4 × (DROP + CREATE) function groups."""
    from pgaccumulator.install import CORE_SQL

    stmts = split_sql_statements(CORE_SQL.read_text(encoding="utf-8"))
    assert len(stmts) == 11
    assert stmts[0] == "CREATE SCHEMA IF NOT EXISTS accum"
    assert stmts[1].startswith("CREATE TABLE IF NOT EXISTS accum.register")
    assert stmts[3].startswith("DROP FUNCTION IF EXISTS accum.register_create")
    assert stmts[4].startswith("CREATE FUNCTION accum.register_create")
    assert stmts[10].startswith("CREATE FUNCTION accum.register_repost")


# ─────────────────────────── RegisterSpec / generator ──────────────────


def test_spec_rejects_bad_name_and_kind() -> None:
    with pytest.raises(ValueError, match="SQL identifier"):
        RegisterSpec(name="not-a-name")
    with pytest.raises(ValueError, match="kind"):
        RegisterSpec(name="ok", kind="mystery")
    with pytest.raises(ValueError, match="name"):
        RegisterSpec(name="ok", dimensions=(("bad-name", "int"),))


def test_spec_rejects_ledger_kind() -> None:
    spec = RegisterSpec(name="ml", kind="ledger")
    with pytest.raises(ValueError, match="ledger"):
        balance_function_sql(spec)
    with pytest.raises(ValueError, match="ledger"):
        turnover_function_sql(spec)


def _table_columns(sql: str) -> set[str]:
    """Set of column lines from RETURNS TABLE( ... ) (without commas)."""
    return {
        line.strip().rstrip(",")
        for line in sql.split("RETURNS TABLE(")[1].split(") AS $$")[0].splitlines()
        if line.strip()
    }


def test_balance_sql_shape() -> None:
    sql = balance_function_sql(STOCK)
    assert sql.startswith("CREATE FUNCTION accum.pga_stock_balance(p_date DATE)")
    assert _table_columns(sql) == {
        "warehouse_id int",
        "stock jsonb",
        "quantity numeric(18,4)",
        "amount numeric(18,2)",
    }
    # jsonb dimension via ->, scalar via ->>::type
    assert "dimensions->'stock'," in sql
    assert "(dimensions->>'warehouse_id')::int," in sql
    assert "WHERE register = 'pga_stock' AND period <= p_date" in sql
    assert "GROUP BY 1, 2;" in sql
    assert "FILTER" not in sql  # balance — no dr/cr


def test_turnover_sql_shape() -> None:
    sql = turnover_function_sql(STOCK)
    assert sql.startswith("CREATE FUNCTION accum.pga_stock_turnover(p_from DATE, p_to DATE)")
    assert _table_columns(sql) == {
        "warehouse_id int",
        "stock jsonb",
        "quantity_dr numeric(18,4)",
        "quantity_cr numeric(18,4)",
        "amount_dr numeric(18,2)",
        "amount_cr numeric(18,2)",
    }
    assert "WHERE register = 'pga_stock' AND period BETWEEN p_from AND p_to" in sql
    assert "FILTER (WHERE (resources->>'quantity')::NUMERIC > 0), 0)" in sql
    assert "ABS((resources->>'quantity')::NUMERIC)" in sql


def test_spec_without_dimensions_has_no_group_by() -> None:
    spec = RegisterSpec(name="total", resources=(("amount", "numeric(18,2)"),))
    sql = balance_function_sql(spec)
    assert "GROUP BY" not in sql
    assert ";END;" in sql or ";\nEND;" in sql


# ─────────────────────────────── install (DB) ──────────────────────────


async def test_install_is_idempotent(conn: AsyncConnection) -> None:
    await install(conn)  # schema already exists from the session fixture — repeat without errors
    n_tables = (
        await conn.execute(
            text("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'accum'")
        )
    ).scalar()
    assert n_tables == 2
    n_funcs = (
        await conn.execute(
            text(
                "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                "WHERE n.nspname = 'accum'"
            )
        )
    ).scalar()
    assert n_funcs == 4


# ─────────────── register_create → register_post → balance ─────────────


async def _create_register(conn: AsyncConnection, spec: RegisterSpec) -> None:
    dimensions = json.dumps(dict(spec.dimensions))
    resources = json.dumps(dict(spec.resources))
    await conn.execute(
        text("SELECT accum.register_create(:name, :kind, :dimensions ::jsonb, :resources ::jsonb)"),
        {"name": spec.name, "kind": spec.kind, "dimensions": dimensions, "resources": resources},
    )


def _movement(recorder: str, period: str, warehouse: int, quantity: float, amount: float) -> str:
    return json.dumps(
        {
            "recorder": recorder,
            "period": period,
            "warehouse_id": warehouse,
            "quantity": quantity,
            "amount": amount,
            # extra fields (e.g. variant_id) must not end up in resources
            "variant_id": 99,
        }
    )


async def test_register_post_balance_turnover(conn: AsyncConnection) -> None:
    await _create_register(conn, STOCK)
    await ensure_functions(conn, STOCK)

    # Receipt of 10 units to warehouse 1 (August) + 5 units to warehouse 2
    batch1 = [_movement("pga:1", "2026-08-01", 1, 10, 1000.00), _movement("pga:2", "2026-08-02", 2, 5, 500.00)]
    await conn.execute(text("SELECT accum.register_post(:reg, :data ::jsonb)"),
                       {"reg": "pga_stock", "data": "[" + ",".join(batch1) + "]"})

    # Partial storno of 3 units at warehouse 1 (September)
    await conn.execute(text("SELECT accum.register_post(:reg, :data ::jsonb)"),
                       {"reg": "pga_stock", "data": "[" + _movement("pga:3", "2026-09-01", 1, -3, -300.00) + "]"})

    # balance as of 2026-08-31 — only August movements
    rows = (await conn.execute(text("SELECT * FROM accum.pga_stock_balance('2026-08-31')"))).fetchall()
    assert len(rows) == 2
    by_wh = {r.warehouse_id: r for r in rows}
    assert by_wh[1].quantity == 10
    assert by_wh[1].amount == 1000.00
    assert by_wh[2].quantity == 5
    # the stock dimension is not set in movements — NULL in the group
    assert by_wh[1].stock is None

    # balance as of 2026-09-30 — including storno
    rows = (await conn.execute(text("SELECT * FROM accum.pga_stock_balance('2026-09-30')"))).fetchall()
    by_wh = {r.warehouse_id: r for r in rows}
    assert by_wh[1].quantity == 7
    assert by_wh[1].amount == 700.00
    assert by_wh[2].quantity == 5

    # turnover for August: warehouse 1 — dr 10, cr 0
    rows = (await conn.execute(
        text("SELECT * FROM accum.pga_stock_turnover('2026-08-01', '2026-08-31')")
    )).fetchall()
    by_wh = {r.warehouse_id: r for r in rows}
    assert by_wh[1].quantity_dr == 10
    assert by_wh[1].quantity_cr == 0
    assert by_wh[2].quantity_dr == 5

    # turnover for the whole period: dr 15, cr 3 at warehouse 1
    rows = (await conn.execute(
        text("SELECT * FROM accum.pga_stock_turnover('2026-08-01', '2026-09-30')")
    )).fetchall()
    by_wh = {r.warehouse_id: r for r in rows}
    assert by_wh[1].quantity_dr == 10
    assert by_wh[1].quantity_cr == 3
    assert by_wh[2].quantity_dr == 5


async def test_register_unpost_and_repost(conn: AsyncConnection) -> None:
    await _create_register(conn, STOCK)
    await ensure_functions(conn, STOCK)

    await conn.execute(text("SELECT accum.register_post(:reg, :data ::jsonb)"),
                       {"reg": "pga_stock", "data": "[" + _movement("pga:10", "2026-08-01", 1, 10, 1000.00) + "]"})
    await conn.execute(text("SELECT accum.register_post(:reg, :data ::jsonb)"),
                       {"reg": "pga_stock", "data": "[" + _movement("pga:11", "2026-08-02", 1, 2, 200.00) + "]"})

    rows = (await conn.execute(text("SELECT * FROM accum.pga_stock_balance('2026-08-31')"))).fetchall()
    assert rows[0].quantity == 12

    # unpost removes the movements of a specific recorder
    await conn.execute(text("SELECT accum.register_unpost('pga_stock', 'pga:10')"))
    rows = (await conn.execute(text("SELECT * FROM accum.pga_stock_balance('2026-08-31')"))).fetchall()
    assert rows[0].quantity == 2

    # repost = unpost + post of the new version
    await conn.execute(text("SELECT accum.register_repost(:reg, 'pga:11', :data ::jsonb)"),
                       {"reg": "pga_stock", "data": "[" + _movement("pga:11", "2026-08-02", 1, 9, 900.00) + "]"})
    rows = (await conn.execute(text("SELECT * FROM accum.pga_stock_balance('2026-08-31')"))).fetchall()
    assert len(rows) == 1
    assert rows[0].quantity == 9
    assert rows[0].amount == 900.00


async def test_register_post_uses_register_resource_declarations(conn: AsyncConnection) -> None:
    """Resource keys come from accum.register, not from a hardcoded list."""
    spec = RegisterSpec(
        name="pga_generic",
        kind="balance",
        dimensions=(("warehouse_id", "int"), ("zone", "text")),
        resources=(("foo", "numeric(18,2)"), ("bar", "numeric(18,2)")),
    )
    await _create_register(conn, spec)
    payload = {
        "recorder": "pga:g1",
        "period": "2026-08-01",
        "warehouse_id": 1,
        "zone": "a",
        "foo": 3,
        "bar": 4,
    }
    await conn.execute(
        text("SELECT accum.register_post(:reg, :data ::jsonb)"),
        {"reg": spec.name, "data": json.dumps([payload])},
    )

    row = (
        await conn.execute(
            text("SELECT dimensions FROM accum.movements WHERE register = :reg"),
            {"reg": spec.name},
        )
    ).one()
    assert row.dimensions == {"warehouse_id": 1, "zone": "a"}


def test_core_sql_is_domain_neutral() -> None:
    from importlib.resources import files

    sql = files("pgaccumulator").joinpath("data/core.sql").read_text()
    tokens = [
        "weight" + "_main",
        "weight" + "_extra",
        "weight" + "_stones",
        "work" + "_amount",
        "metal" + "_amount",
    ]
    for token in tokens:
        assert token not in sql
