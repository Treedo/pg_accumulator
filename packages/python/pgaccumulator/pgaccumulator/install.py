"""Idempotent installation of the pgaccumulator SQL core.

The core (schema ``accum``, tables ``register``/``movements``, functions
``register_create/post/unpost/repost``) lives in the ``data/core.sql``
package data file. ``install()`` executes its statements one by one within
a transaction controlled by the caller.

Works with any SQLAlchemy connection — FastAPI is not required.
"""

from __future__ import annotations

from importlib import resources

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

CORE_SQL = resources.files("pgaccumulator") / "data" / "core.sql"


def split_sql_statements(sql: str) -> list[str]:
    """Split SQL text into individual statements on ';'.

    Aware of '--' comments, single/double quotes (escaped by doubling), and
    dollar-quoted plpgsql bodies (``$$ ... $$`` / ``$tag$ ... $tag$``), where
    ';' inside is not a separator.
    """
    statements: list[str] = []
    n = len(sql)
    i = 0
    while i < n:
        # Skip whitespace and comments before a statement (character by character)
        while i < n and (sql[i].isspace() or sql.startswith("--", i)):
            if sql[i].isspace():
                i += 1
            else:
                j = sql.find("\n", i)
                i = n if j == -1 else j + 1
        if i >= n:
            break
        end = _statement_end(sql, i)
        stmt = sql[i:end].strip()
        if stmt:
            statements.append(stmt)
        i = end + 1  # i points at ';' or end of text
    return statements


def _statement_end(sql: str, start: int) -> int:
    """Index of the ';' that terminates the statement starting at ``start`` (or text length)."""
    n = len(sql)
    i = start
    while i < n:
        c = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if c == "-" and nxt == "-":
            j = sql.find("\n", i)
            i = n if j == -1 else j
            continue
        if c == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    break
                i += 1
        elif c == '"':
            i += 1
            while i < n:
                if sql[i] == '"':
                    if i + 1 < n and sql[i + 1] == '"':
                        i += 2
                        continue
                    break
                i += 1
        elif c == "$":
            # Dollar-quoted body: $$ ... $$ or $tag$ ... $tag$
            close = sql.find("$", i + 1)
            tag = sql[i + 1 : close] if close != -1 else ""
            if close != -1 and all(ch.isalnum() or ch == "_" for ch in tag):
                closing = sql.find("$" + tag + "$", close + 1)
                i = closing + len(tag) + 2 if closing != -1 else n
                continue
        elif c == ";":
            return i
        i += 1
    return n


async def install(conn: AsyncConnection) -> None:
    """Idempotent installation of the accumulator core.

    Creates the ``accum`` schema, the ``accum.register``/``accum.movements``
    tables, and the ``register_create/post/unpost/repost`` functions (drop → create).
    Safe to call repeatedly. The caller controls the transaction.
    """
    for statement in split_sql_statements(CORE_SQL.read_text(encoding="utf-8")):
        await conn.execute(text(statement))
