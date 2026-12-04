"""Client for the PostgreSQL extension ``pg_accumulator`` (standalone project).

Unlike ``install.py`` (the JSONB core), this module works with
the real extension: ``CREATE EXTENSION pg_accumulator`` creates the ``accum``
schema with partitioned movement tables, daily/monthly/yearly totals,
an O(1) balance cache, and read functions.

The wire protocol of ``accum.register_post/unpost/repost`` is compatible with
the legacy core (a movement is a flat JSON object
``{recorder, period, <dimensions>, <resources>}``, a batch is an array of such
objects), so the posting client works unchanged. This module provides the
ensure steps (extension installation, ``register_create`` from a spec) and
read helpers in the extension's jsonb format.

The package does not depend on FastAPI — it works with any SQLAlchemy connection.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from pgaccumulator.spec import _NAME_RE, RegisterSpec

_EXTENSION_NAME = "pg_accumulator"


def _json(value: Any) -> str:
    """Serialize to JSON keeping Decimal/date as strings."""
    return json.dumps(value, default=str)


def _parse_json(raw: str | dict | list) -> Any:
    """Parse jsonb responses; numbers stay Decimal (accounting precision)."""
    if isinstance(raw, (dict, list)):
        return raw
    return json.loads(raw, parse_float=Decimal)


async def ensure_extension(conn: AsyncConnection) -> None:
    """Install the extension if it is missing (requires a superuser).

    Idempotent; the caller controls the transaction. Usually the extension is
    already created at database initialization (docker-entrypoint-initdb.d) —
    in that case this step only checks that it is present.
    """
    installed = await conn.scalar(
        text("SELECT count(*) FROM pg_extension WHERE extname = :name"),
        {"name": _EXTENSION_NAME},
    )
    if installed:
        return
    try:
        await conn.execute(text(f"CREATE EXTENSION {_EXTENSION_NAME}"))
    except Exception as exc:
        raise RuntimeError(
            f"Extension {_EXTENSION_NAME} is missing and cannot be created "
            "(superuser privileges are required, or a postgres image with the "
            "extension installed — see docker/Dockerfile.pg16 in the standalone repo)"
        ) from exc


async def extension_ensure_register(conn: AsyncConnection, spec: RegisterSpec) -> bool:
    """Create a register in the extension from a spec (``register_create``).

    Returns ``True`` if the register was created, ``False`` if it already existed.
    Idempotent; the caller controls the transaction.
    """
    exists = await conn.scalar(
        text("SELECT count(*) FROM accum.register_list() r WHERE r.name = :name"),
        {"name": spec.name},
    )
    if exists:
        return False
    await conn.execute(
        text("SELECT accum.register_create(:name, CAST(:dims AS jsonb), CAST(:res AS jsonb), :kind)"),
        {
            "name": spec.name,
            "dims": _json(dict(spec.dimensions)),
            "res": _json(dict(spec.resources)),
            "kind": spec.kind,
        },
    )
    return True


def _require_name(register: str) -> None:
    if not _NAME_RE.fullmatch(register):
        raise ValueError(f"Register name must be a SQL identifier: {register!r}")


def _dims_json(dimensions: Mapping[str, Any] | None) -> str | None:
    return None if dimensions is None else _json(dimensions)


def _date_arg(value: date | datetime | str | None) -> date | datetime | None:
    """Date parameters as objects (asyncpg encodes them to timestamptz natively).

    Naive dates are treated as UTC — deterministic regardless of the server TZ.
    """
    if value is None or isinstance(value, date) and not isinstance(value, datetime):
        return value
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(value))


async def balance(
    conn: AsyncConnection,
    register: str,
    *,
    dimensions: Mapping[str, Any] | None = None,
    at_date: date | datetime | str | None = None,
) -> dict:
    """Current (or as-of-date) balance from ``accum.{register}_balance`` → jsonb.

    Returns a single object with resource sums; if an incomplete set of
    dimensions is given, a sum over the subset. For a row-wise report see
    ``balance_rows``.
    """
    _require_name(register)
    raw = await conn.scalar(
        text(
            f"SELECT accum.{register}_balance("
            "CAST(:dims AS jsonb), CAST(:at_date AS timestamptz))::text"
        ),
        {"dims": _dims_json(dimensions), "at_date": _date_arg(at_date)},
    )
    return {} if raw is None else _parse_json(raw)


async def balance_rows(
    conn: AsyncConnection,
    spec: RegisterSpec,
    *,
    filters: Mapping[str, Any] | None = None,
) -> list[dict]:
    """Balance rows from ``{register}_balance_cache`` (dimensions + resources).

    Reading the cache directly is the extension's documented pattern for reports.
    ``filters`` — equality on dimensions (bound parameters, no SQL injection).
    """
    dims = [name for name, _ in spec.dimensions]
    res = [name for name, _ in spec.resources]
    columns = ", ".join(dims + res) if dims + res else "1"
    where = ""
    params: dict[str, Any] = {}
    if filters:
        clauses = []
        for i, (name, value) in enumerate(filters.items()):
            if name not in dims:
                raise ValueError(f"Unknown dimension in filter: {name!r}")
            param = f"f{i}"
            clauses.append(f"{name} = :{param}")
            params[param] = value
        where = " WHERE " + " AND ".join(clauses)
    order = f" ORDER BY {', '.join(dims)}" if dims else ""
    result = await conn.execute(
        text(
            f"SELECT {columns} FROM accum.{spec.name}_balance_cache"
            f"{where}{order}"
        ),
        params,
    )
    return [dict(row._mapping) for row in result]


async def turnover(
    conn: AsyncConnection,
    register: str,
    *,
    from_date: date | datetime | str,
    to_date: date | datetime | str,
    dimensions: Mapping[str, Any] | None = None,
    group_by: list[str] | None = None,
) -> list[dict]:
    """Turnover for a period: ``accum.{register}_turnover`` → SETOF jsonb.

    ``group_by`` — list of dimensions to group by (without it — the overall net).
    """
    _require_name(register)
    for name in group_by or ():
        if not _NAME_RE.fullmatch(name):
            raise ValueError(f"Invalid dimension name in group_by: {name!r}")
    result = await conn.execute(
        text(
            f"SELECT t::text FROM accum.{register}_turnover("
            "CAST(:from_d AS timestamptz), CAST(:to_d AS timestamptz), "
            "CAST(:dims AS jsonb), CAST(:group_by AS jsonb)) t"
        ),
        {
            "from_d": _date_arg(from_date),
            "to_d": _date_arg(to_date),
            "dims": _dims_json(dimensions),
            "group_by": _json(group_by or []),
        },
    )
    return [_parse_json(row[0]) for row in result if row[0] is not None]


async def movements(
    conn: AsyncConnection,
    register: str,
    *,
    recorder: str | None = None,
    from_date: date | datetime | str | None = None,
    to_date: date | datetime | str | None = None,
    dimensions: Mapping[str, Any] | None = None,
) -> list[dict]:
    """Register movements: ``accum.{register}_movements`` → SETOF jsonb."""
    _require_name(register)
    result = await conn.execute(
        text(
            f"SELECT t::text FROM accum.{register}_movements("
            ":recorder, CAST(:from_d AS timestamptz), CAST(:to_d AS timestamptz), "
            "CAST(:dims AS jsonb)) t"
        ),
        {
            "recorder": recorder,
            "from_d": _date_arg(from_date),
            "to_d": _date_arg(to_date),
            "dims": _dims_json(dimensions),
        },
    )
    return [_parse_json(row[0]) for row in result if row[0] is not None]
