"""Pure SQL builders for MySQL and Spanner GoogleSQL (unit-testable without databases)."""
from __future__ import annotations

from typing import Any, Sequence

from app.connectors.base import AggSpec


class Params:
    """Collects parameters for a dialect: MySQL uses positional %s, Spanner uses named @pN."""

    def __init__(self, named: bool):
        self.named = named
        self.values: list[Any] = []
        self.types: list[str | None] = []

    def add(self, value: Any, type_: str | None = None) -> str:
        self.values.append(value)
        self.types.append(type_)
        return f"@p{len(self.values) - 1}" if self.named else "%s"

    def as_dict(self) -> dict[str, Any]:
        return {f"p{i}": v for i, v in enumerate(self.values)}

    def type_dict(self) -> dict[str, str | None]:
        return {f"p{i}": t for i, t in enumerate(self.types)}


def quote(identifier: str) -> str:
    """Backtick quoting is valid in both MySQL and Spanner GoogleSQL."""
    return "`" + identifier.replace("`", "``") + "`"


def _key_expr(col: str, binary: bool) -> str:
    return f"CAST({quote(col)} AS BINARY)" if binary else quote(col)


def tuple_greater(
    cols: Sequence[str], values: Sequence[Any], params: Params, types: Sequence[str | None] | None = None,
    binary: Sequence[bool] | None = None,
) -> str:
    """(c1, c2, ...) > (v1, v2, ...) expanded so both engines can use the PK index."""
    types = types or [None] * len(cols)
    binary = binary or [False] * len(cols)
    ors = []
    for i in range(len(cols)):
        ands = []
        for j in range(i):
            ands.append(f"{_key_expr(cols[j], binary[j])} = {params.add(values[j], types[j])}")
        ands.append(f"{_key_expr(cols[i], binary[i])} > {params.add(values[i], types[i])}")
        ors.append("(" + " AND ".join(ands) + ")")
    return "(" + " OR ".join(ors) + ")"


def tuple_less_equal(
    cols: Sequence[str], values: Sequence[Any], params: Params, types: Sequence[str | None] | None = None,
    binary: Sequence[bool] | None = None,
) -> str:
    """(c1, c2, ...) <= (v1, v2, ...)."""
    types = types or [None] * len(cols)
    binary = binary or [False] * len(cols)
    ors = []
    n = len(cols)
    for i in range(n):
        ands = []
        for j in range(i):
            ands.append(f"{_key_expr(cols[j], binary[j])} = {params.add(values[j], types[j])}")
        op = "<=" if i == n - 1 else "<"
        ands.append(f"{_key_expr(cols[i], binary[i])} {op} {params.add(values[i], types[i])}")
        ors.append("(" + " AND ".join(ands) + ")")
    return "(" + " OR ".join(ors) + ")"


def build_range_select(
    table: str, columns: list[str], pk: list[str], *, named: bool,
    after: Sequence[Any] | None = None, until: Sequence[Any] | None = None,
    lower: Any = None, upper: Any = None, limit: int | None = None,
    pk_types: Sequence[str | None] | None = None, binary: Sequence[bool] | None = None,
) -> tuple[str, Params]:
    """SELECT cols FROM t WHERE [pk0 >= lower] [pk0 <= upper] [pk > after] [pk <= until] ORDER BY pk [LIMIT n]."""
    params = Params(named)
    first_type = pk_types[0] if pk_types else None
    conds = []
    if lower is not None:
        conds.append(f"{quote(pk[0])} >= {params.add(lower, first_type)}")
    if upper is not None:
        conds.append(f"{quote(pk[0])} <= {params.add(upper, first_type)}")
    if after is not None:
        conds.append(tuple_greater(pk, after, params, pk_types, binary))
    if until is not None:
        conds.append(tuple_less_equal(pk, until, params, pk_types, binary))
    sql = f"SELECT {', '.join(quote(c) for c in columns)} FROM {quote(table)}"
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    binary = binary or [False] * len(pk)
    sql += " ORDER BY " + ", ".join(_key_expr(c, b) for c, b in zip(pk, binary))
    if limit is not None:
        sql += f" LIMIT {int(limit)}"
    return sql, params


def build_aggregate_select(table: str, specs: list[AggSpec], *, dialect: str, column_types: dict[str, str] | None = None) -> tuple[str, list[str]]:
    """Single scan computing COUNT(*) plus every requested aggregate. Returns (sql, keys in select order)."""
    column_types = column_types or {}
    exprs = ["COUNT(*)"]
    keys = ["count:*"]
    for s in specs:
        c = quote(s.column)
        if s.kind == "count":
            e = f"COUNT({c})"
        elif s.kind == "sum":
            if dialect == "spanner" and column_types.get(s.column) == "INT64":
                e = f"SUM(CAST({c} AS NUMERIC))"  # avoid INT64 overflow
            else:
                e = f"SUM({c})"
        elif s.kind == "min":
            e = f"MIN({c})"
        elif s.kind == "max":
            e = f"MAX({c})"
        elif s.kind == "sum_len":
            e = f"SUM(CHAR_LENGTH({c}))"
        elif s.kind == "sum_bytes":
            e = f"SUM(LENGTH({c}))" if dialect == "mysql" else f"SUM(BYTE_LENGTH({c}))"
        else:
            raise ValueError(f"unknown aggregate kind {s.kind}")
        exprs.append(e)
        keys.append(s.key)
    return f"SELECT {', '.join(exprs)} FROM {quote(table)}", keys


def build_group_counts(table: str, column: str) -> str:
    c = quote(column)
    return f"SELECT {c}, COUNT(*) FROM {quote(table)} GROUP BY {c}"


def build_orphan_key_count(
    table: str,
    columns: list[str],
    ref_table: str,
    ref_columns: list[str],
    *,
    hash_join_hint: bool = False,
) -> str:
    """Fast distinct-key anti-join: returns 0 iff there are zero orphan rows (avoids 2.9M-row nested loops)."""
    cols_csv = ", ".join(quote(col) for col in columns)
    not_null = " AND ".join(f"{quote(col)} IS NOT NULL" for col in columns)
    join = " AND ".join(f"p.{quote(rc)} = c.{quote(col)}" for col, rc in zip(columns, ref_columns))
    null_check = f"p.{quote(ref_columns[0])} IS NULL"
    hint = "@{JOIN_METHOD=HASH_JOIN}" if hash_join_hint else ""
    return (
        f"SELECT COUNT(*) FROM ("
        f"SELECT DISTINCT {cols_csv} FROM {quote(table)} WHERE {not_null}"
        f") AS c LEFT JOIN{hint} {quote(ref_table)} AS p ON {join} WHERE {null_check}"
    )


def build_orphan_count(
    table: str,
    columns: list[str],
    ref_table: str,
    ref_columns: list[str],
    *,
    hash_join_hint: bool = False,
) -> str:
    not_null = " AND ".join(f"c.{quote(col)} IS NOT NULL" for col in columns)
    join = " AND ".join(f"p.{quote(rc)} = c.{quote(col)}" for col, rc in zip(columns, ref_columns))
    null_check = f"p.{quote(ref_columns[0])} IS NULL"
    hint = "@{JOIN_METHOD=HASH_JOIN}" if hash_join_hint else ""
    return (
        f"SELECT COUNT(*) FROM {quote(table)} AS c "
        f"LEFT JOIN{hint} {quote(ref_table)} AS p ON {join} "
        f"WHERE {not_null} AND {null_check}"
    )


def build_key_lookup(table: str, columns: list[str], pk: list[str], n_keys: int) -> str:
    """MySQL: SELECT ... WHERE (pk1, pk2) IN ((%s,%s), ...)."""
    if len(pk) == 1:
        where = f"{quote(pk[0])} IN ({', '.join(['%s'] * n_keys)})"
    else:
        tup = "(" + ", ".join(["%s"] * len(pk)) + ")"
        where = f"({', '.join(quote(c) for c in pk)}) IN ({', '.join([tup] * n_keys)})"
    return f"SELECT {', '.join(quote(c) for c in columns)} FROM {quote(table)} WHERE {where}"
