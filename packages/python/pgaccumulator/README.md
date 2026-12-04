# pgaccumulator

PostgreSQL accumulator pattern — registers, movements, balances/turnover.
Apache-2.0, PyPI: `pgaccumulator`. Does not depend on FastAPI — works
with any SQLAlchemy connection.

## What's in the package

- **SQL core as package data** (`pgaccumulator/data/core.sql`): schema `accum`,
  tables `accum.register` / `accum.movements`, functions
  `register_create` / `register_post` / `register_unpost` / `register_repost`.
  Installation is idempotent: `CREATE ... IF NOT EXISTS` for the schema/tables,
  functions — `DROP → CREATE`.
- **`balance`/`turnover` generator from a register specification**
  (`RegisterSpec`): for a `balance` register, `accum.{name}_balance(DATE)` is
  generated (balances as of a date, resource sums grouped by dimensions) along
  with `accum.{name}_turnover(DATE,DATE)` (turnover for a period,
  each resource as `{res}_dr` / `{res}_cr` pairs).
  `ledger` registers (Dr/Cr) are not covered by the generator — the
  corresponding functions are written manually in the domain.

Solution-specific balance/turnover functions (custom resources or additional
dimensions) are solution content, not part of the package.

## Installation

```bash
pip install -e packages/python/pgaccumulator   # development in the monorepo
pip install pgaccumulator                      # from PyPI (Phase 4)
```

## Example

```python
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from pgaccumulator import RegisterSpec, ensure_functions, install

spec = RegisterSpec(
    name="stock",
    kind="balance",
    dimensions=(("warehouse_id", "int"), ("stock", "jsonb")),
    resources=(("quantity", "numeric(18,4)"), ("amount", "numeric(18,2)")),
)

engine = create_async_engine("postgresql+asyncpg://user:pass@localhost/db")

async def bootstrap() -> None:
    async with engine.begin() as conn:
        await install(conn)  # core: accum schema + tables + register_* functions
        # register row (the specification is stored in accum.register)
        await conn.execute(text(
            "SELECT accum.register_create('stock', 'balance', "
            "{'warehouse_id': 'int', 'stock': 'jsonb'}::jsonb, "
            "{'quantity': 'numeric(18,4)', 'amount': 'numeric(18,2)'}::jsonb)"
        ))
        await ensure_functions(conn, spec)  # accum.stock_balance/turnover from the spec
```

Posting movements — via `accum.register_post('stock', <jsonb array>)`
(recorder = `{doc_code}:{id}`, storno — reversed movements with the same recorder),
balances — `SELECT * FROM accum.stock_balance(:date)`.

## Verification

```bash
pip install -e ".[test]"
PGACCUMULATOR_TEST_DB="postgresql+asyncpg://postgres:postgres@localhost:5432/pgaccumulator_test" \
  pytest -q            # standalone: install → register_post → balance, without FastAPI
```

## Status

Skeleton — item 1.1; SQL core and generator — item 1.2 of the platform
split checklist (`docs/development/platform-split-checklist.md`).
