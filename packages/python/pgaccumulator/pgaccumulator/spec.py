"""Generation of ``balance``/``turnover`` SQL functions from a register spec.

A register specification (kind ``balance``) describes dimensions and resources as data:

    RegisterSpec(
        name="stock",
        kind="balance",
        dimensions=(("warehouse_id", "int"), ("stock", "jsonb")),
        resources=(("quantity", "numeric(18,4)"), ("amount", "numeric(18,2)")),
    )

It generates ``accum.{name}_balance(DATE)`` (balances as of a date: resource
sums grouped by dimensions) and ``accum.{name}_turnover(DATE,DATE)`` (turnover
for a period: each resource as ``{res}_dr``/``{res}_cr`` pairs).

The generator covers ``balance`` registers only; ``ledger`` registers (Dr/Cr)
are not covered — the corresponding functions are written manually in the
solution's domain SQL layer.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

_NAME_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_KIND: tuple[Literal["balance", "ledger"], ...] = ("balance", "ledger")

# SQL type stored as a JSONB object in movements (dimensions->'name'),
# as opposed to scalars (dimensions->>'name'::type)
_JSONB_TYPES = {"jsonb"}


@dataclass(frozen=True)
class RegisterSpec:
    """Accumulator register specification.

    ``dimensions``/``resources`` — ordered (name, SQL type) pairs:
    dimensions may be of any scalar type or ``jsonb``,
    resources — numeric (``numeric(18,4)`` etc.).
    """

    name: str
    kind: Literal["balance", "ledger"] = "balance"
    dimensions: tuple[tuple[str, str], ...] = ()
    resources: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if not _NAME_RE.fullmatch(self.name):
            raise ValueError(
                f"RegisterSpec.name must be a SQL identifier: {self.name!r}"
            )
        if self.kind not in _KIND:
            raise ValueError(f"RegisterSpec.kind must be one of {_KIND}: {self.kind!r}")
        for label, pairs in (("dimensions", self.dimensions), ("resources", self.resources)):
            for name, sql_type in pairs:
                if not _NAME_RE.fullmatch(name):
                    raise ValueError(f"RegisterSpec.{label}: invalid name {name!r}")
                if not sql_type.strip():
                    raise ValueError(f"RegisterSpec.{label}: empty SQL type for {name!r}")


def _dimension_expr(name: str, sql_type: str) -> str:
    if sql_type.lower() in _JSONB_TYPES:
        return f"dimensions->'{name}'"
    return f"(dimensions->>'{name}')::{sql_type}"


def _resource_sum(resource: str) -> str:
    return f"COALESCE(SUM((resources->>'{resource}')::NUMERIC), 0)"


def _output_columns_sql(spec: RegisterSpec, *, turnover: bool) -> str:
    """RETURNS TABLE rows: dimensions as-is, resources as sums or dr/cr pairs."""
    lines: list[str] = []
    for name, sql_type in spec.dimensions:
        lines.append(f"    {name} {sql_type},")
    for name, sql_type in spec.resources:
        if turnover:
            lines.append(f"    {name}_dr {sql_type},")
            lines.append(f"    {name}_cr {sql_type},")
        else:
            lines.append(f"    {name} {sql_type},")
    if lines:
        lines[-1] = lines[-1].rstrip(",")
    return "\n".join(lines)


def _select_lines(spec: RegisterSpec, *, turnover: bool) -> list[str]:
    """SELECT rows: dimensions + resource sums (with dr/cr FILTER for turnover)."""
    lines = ["SELECT"]
    for name, sql_type in spec.dimensions:
        lines.append(f"    {_dimension_expr(name, sql_type)},")
    for name, _ in spec.resources:
        if turnover:
            lines.append(
                f"    COALESCE(SUM((resources->>'{name}')::NUMERIC)"
                f"\n        FILTER (WHERE (resources->>'{name}')::NUMERIC > 0), 0),"
            )
            lines.append(
                f"    COALESCE(SUM(ABS((resources->>'{name}')::NUMERIC))"
                f"\n        FILTER (WHERE (resources->>'{name}')::NUMERIC < 0), 0),"
            )
        else:
            lines.append(f"    {_resource_sum(name)},")
    lines[-1] = lines[-1].rstrip(",")
    return lines


def _group_by_sql(spec: RegisterSpec) -> str:
    if not spec.dimensions:
        return ";"
    positions = ", ".join(str(i) for i in range(1, len(spec.dimensions) + 1))
    return f"GROUP BY {positions};"


def balance_function_sql(spec: RegisterSpec) -> str:
    """SQL that creates ``accum.{name}_balance(DATE)`` for a balance register."""
    _require_balance(spec)
    body = "\n".join(_select_lines(spec, turnover=False))
    return f"""CREATE FUNCTION accum.{spec.name}_balance(p_date DATE)
RETURNS TABLE(
{_output_columns_sql(spec, turnover=False)}
) AS $$
BEGIN
    RETURN QUERY
    {body}
    FROM accum.movements
    WHERE register = '{spec.name}' AND period <= p_date
    {_group_by_sql(spec)}
END;
$$ LANGUAGE plpgsql"""


def turnover_function_sql(spec: RegisterSpec) -> str:
    """SQL that creates ``accum.{name}_turnover(DATE,DATE)`` for a balance register."""
    _require_balance(spec)
    body = "\n".join(_select_lines(spec, turnover=True))
    return f"""CREATE FUNCTION accum.{spec.name}_turnover(p_from DATE, p_to DATE)
RETURNS TABLE(
{_output_columns_sql(spec, turnover=True)}
) AS $$
BEGIN
    RETURN QUERY
    {body}
    FROM accum.movements
    WHERE register = '{spec.name}' AND period BETWEEN p_from AND p_to
    {_group_by_sql(spec)}
END;
$$ LANGUAGE plpgsql"""


def _require_balance(spec: RegisterSpec) -> None:
    if spec.kind != "balance":
        raise ValueError(
            f"The balance/turnover generator supports only kind='balance'; "
            f"register {spec.name!r} has kind={spec.kind!r} (ledger — domain SQL)"
        )


async def ensure_functions(conn: AsyncConnection, spec: RegisterSpec) -> None:
    """Create ``accum.{name}_balance``/``accum.{name}_turnover`` (drop → create).

    Idempotent; the caller controls the transaction.
    """
    _require_balance(spec)
    for function in (f"{spec.name}_balance", f"{spec.name}_turnover"):
        await conn.execute(text(f"DROP FUNCTION IF EXISTS accum.{function}"))
    await conn.execute(text(balance_function_sql(spec)))
    await conn.execute(text(turnover_function_sql(spec)))
