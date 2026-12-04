"""pgaccumulator — PostgreSQL accumulator pattern (registers, movements, balance/turnover).

Schema ``accum``: tables ``register``/``movements``, functions
``register_create/post/unpost/repost`` — the SQL core is shipped as package data
(``data/core.sql``) and installed by ``install()``. Register-specific SQL
functions ``{register}_balance``/``{register}_turnover`` are generated from a
``RegisterSpec`` (see ``spec.py``).

The package does not depend on FastAPI — it works with any SQLAlchemy connection.
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from pgaccumulator.extension import (
    balance,
    balance_rows,
    ensure_extension,
    extension_ensure_register,
    movements,
    turnover,
)
from pgaccumulator.install import install, split_sql_statements
from pgaccumulator.spec import (
    RegisterSpec,
    balance_function_sql,
    ensure_functions,
    turnover_function_sql,
)

try:
    __version__ = version("pgaccumulator")
except PackageNotFoundError:  # running from a source tree without an installed distribution
    __version__ = "0.0.0+unknown"

__all__ = [
    "RegisterSpec",
    "balance",
    "balance_function_sql",
    "balance_rows",
    "ensure_extension",
    "ensure_functions",
    "extension_ensure_register",
    "install",
    "movements",
    "split_sql_statements",
    "turnover",
    "turnover_function_sql",
]
