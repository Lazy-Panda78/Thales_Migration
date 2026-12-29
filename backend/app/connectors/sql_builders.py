"""Pure SQL builders for MySQL, PostgreSQL, SQLite, MSSQL, Oracle, and Spanner GoogleSQL."""
from __future__ import annotations

from typing import Any, Sequence

from app.connectors.base import AggSpec


class Params:
    """Collects query parameters for a SQL dialect."""

    def __init__(self, named: bool, placeholder: str = "%s"):
        self.named = named
        self.placeholder = placeholder
        self.values: list[Any] = []
        self.types: list[str | None] = []

    def add(self, value: Any, type_: str | None = None) -> str:
        self.values.append(value)
        self.types.append(type_)
        idx = len(self.values) - 1
        if self.named:
            return f"@p{idx}"
        if self.placeholder == ":p":
            return f":p{idx}"
        return self.placeholder

    def as_dict(self) -> dict[str, Any]:
        return {f"p{i}": v for i, v in enumerate(self.values)}

    def type_dict(self) -> dict[str, str | None]:
        return {f"p{i}": t for i, t in enumerate(self.types)}


def quote(identifier: str, dialect: str = "mysql") -> str:
    """Dialect-aware identifier quoting (defaults to backticks for MySQL & Spanner)."""
    d = (dialect or "mysql").lower()
    if d in ("postgresql", "postgres", "sqlite", "oracle"):
        return '"' + identifier.replace('"', '""') + '"'
    if d in ("mssql", "tsql", "sqlserver"):
        return "[" + identifier.replace("]", "]]") + "]"
    return "`" + identifier.replace("`", "``") + "`"


def _key_expr(col: str, binary: bool, dialect: str = "mysql") -> str:
    q = quote(col, dialect)
    if not binary:
        return q
    d = (dialect or "mysql").lower()
    if d in ("postgresql", "postgres"):
        return f'({q} COLLATE "C")'
    if d == "sqlite":
        return f"({q} COLLATE BINARY)"
    if d in ("mssql", "tsql", "sqlserver"):
        return f"({q} COLLATE Latin1_General_BIN2)"
    if d == "oracle":
        return q
    return f"CAST({q} AS BINARY)"


def tuple_greater(
    cols: Sequence[str],
    values: Sequence[Any],
    params: Params,
    types: Sequence[str | None] | None = None,
    binary: Sequence[bool] | None = None,
    dialect: str = "mysql",
) -> str:
    """(c1, c2, ...) > (v1, v2, ...) expanded so every SQL engine can use the PK index."""
    types = types or [None] * len(cols)
    binary = binary or [False] * len(cols)
    ors = []
    for i in range(len(cols)):
        ands = []
        for j in range(i):
            ands.append(f"{_key_expr(cols[j], binary[j], dialect)} = {params.add(values[j], types[j])}")
        ands.append(f"{_key_expr(cols[i], binary[i], dialect)} > {params.add(values[i], types[i])}")
        ors.append("(" + " AND ".join(ands) + ")")
    return "(" + " OR ".join(ors) + ")"


def tuple_less_equal(
    cols: Sequence[str],
    values: Sequence[Any],
    params: Params,
    types: Sequence[str | None] | None = None,
    binary: Sequence[bool] | None = None,
    dialect: str = "mysql",
) -> str:
    """(c1, c2, ...) <= (v1, v2, ...)."""
    types = types or [None] * len(cols)
    binary = binary or [False] * len(cols)
    ors = []
    n = len(cols)
    for i in range(n):
        ands = []
        for j in range(i):
            ands.append(f"{_key_expr(cols[j], binary[j], dialect)} = {params.add(values[j], types[j])}")
        op = "<=" if i == n - 1 else "<"
        ands.append(f"{_key_expr(cols[i], binary[i], dialect)} {op} {params.add(values[i], types[i])}")
        ors.append("(" + " AND ".join(ands) + ")")
    return "(" + " OR ".join(ors) + ")"


def build_range_select(
    table: str,
    columns: list[str],
    pk: list[str],
    *,
    named: bool,
    after: Sequence[Any] | None = None,
    until: Sequence[Any] | None = None,
    lower: Any = None,
    upper: Any = None,
    limit: int | None = None,
    pk_types: Sequence[str | None] | None = None,
    binary: Sequence[bool] | None = None,
    dialect: str = "mysql",
    placeholder: str = "%s",
    table_ref: str | None = None,
) -> tuple[str, Params]:
    """SELECT cols FROM t WHERE [pk0 >= lower] [pk0 <= upper] [pk > after] [pk <= until] ORDER BY pk [LIMIT n]."""
    d = (dialect or "mysql").lower()
    params = Params(named, placeholder=placeholder)
    first_type = pk_types[0] if pk_types else None
    conds = []
    if lower is not None:
        conds.append(f"{quote(pk[0], d)} >= {params.add(lower, first_type)}")
    if upper is not None:
        conds.append(f"{quote(pk[0], d)} <= {params.add(upper, first_type)}")
    if after is not None:
        conds.append(tuple_greater(pk, after, params, pk_types, binary, dialect=d))
    if until is not None:
        conds.append(tuple_less_equal(pk, until, params, pk_types, binary, dialect=d))
    tref = table_ref or quote(table, d)
    top_prefix = f"TOP {int(limit)} " if (limit is not None and d in ("mssql", "tsql", "sqlserver")) else ""
    sql = f"SELECT {top_prefix}{', '.join(quote(c, d) for c in columns)} FROM {tref}"
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    binary = binary or [False] * len(pk)
    sql += " ORDER BY " + ", ".join(_key_expr(c, b, d) for c, b in zip(pk, binary))
    if limit is not None:
        if d == "oracle":
            sql += f" FETCH FIRST {int(limit)} ROWS ONLY"
        elif d not in ("mssql", "tsql", "sqlserver"):
            sql += f" LIMIT {int(limit)}"
    return sql, params


def build_aggregate_select(
    table: str,
    specs: list[AggSpec],
    *,
    dialect: str,
    column_types: dict[str, str] | None = None,
    table_ref: str | None = None,
) -> tuple[str, list[str]]:
    """Single scan computing COUNT(*) plus every requested aggregate. Returns (sql, keys in select order)."""
    d = (dialect or "mysql").lower()
    column_types = column_types or {}
    exprs = ["COUNT(*)"]
    keys = ["count:*"]
    for s in specs:
        c = quote(s.column, d)
        if s.kind == "count":
            e = f"COUNT({c})"
        elif s.kind == "sum":
            if d == "spanner" and column_types.get(s.column) == "INT64":
                e = f"SUM(CAST({c} AS NUMERIC))"  # avoid INT64 overflow
            elif d in ("postgresql", "postgres"):
                e = f"SUM({c})"
            elif d in ("mssql", "tsql", "sqlserver"):
                e = f"SUM(CAST({c} AS DECIMAL(38, 9)))"
            else:
                e = f"SUM({c})"
        elif s.kind == "min":
            e = f"MIN({c})"
        elif s.kind == "max":
            e = f"MAX({c})"
        elif s.kind == "sum_len":
            if d in ("sqlite", "oracle"):
                e = f"SUM(LENGTH({c}))"
            elif d in ("mssql", "tsql", "sqlserver"):
                e = f"SUM(CAST(LEN({c}) AS BIGINT))"
            else:
                e = f"SUM(CHAR_LENGTH({c}))"
        elif s.kind == "sum_bytes":
            if d == "mysql":
                e = f"SUM(LENGTH({c}))"
            elif d in ("postgresql", "postgres"):
                e = f"SUM(OCTET_LENGTH({c}))"
            elif d == "sqlite":
                e = f"SUM(LENGTH(CAST({c} AS BLOB)))"
            elif d in ("mssql", "tsql", "sqlserver"):
                e = f"SUM(CAST(DATALENGTH({c}) AS BIGINT))"
            elif d == "oracle":
                e = f"SUM(DBMS_LOB.GETLENGTH({c}))"
            else:
                e = f"SUM(BYTE_LENGTH({c}))"
        else:
            raise ValueError(f"unknown aggregate kind {s.kind}")
        exprs.append(e)
        keys.append(s.key)
    tref = table_ref or quote(table, d)
    return f"SELECT {', '.join(exprs)} FROM {tref}", keys


def build_group_counts(table: str, column: str, *, dialect: str = "mysql", table_ref: str | None = None) -> str:
    d = (dialect or "mysql").lower()
    c = quote(column, d)
    tref = table_ref or quote(table, d)
    return f"SELECT {c}, COUNT(*) FROM {tref} GROUP BY {c}"


def build_orphan_key_count(
    table: str,
    columns: list[str],
    ref_table: str,
    ref_columns: list[str],
    *,
    hash_join_hint: bool = False,
    dialect: str = "mysql",
    table_ref: str | None = None,
    ref_table_ref: str | None = None,
) -> str:
    """Fast distinct-key anti-join: returns 0 iff there are zero orphan rows."""
    d = (dialect or "mysql").lower()
    cols_csv = ", ".join(quote(col, d) for col in columns)
    not_null = " AND ".join(f"{quote(col, d)} IS NOT NULL" for col in columns)
    join = " AND ".join(f"p.{quote(rc, d)} = c.{quote(col, d)}" for col, rc in zip(columns, ref_columns))
    null_check = f"p.{quote(ref_columns[0], d)} IS NULL"
    hint = "@{JOIN_METHOD=HASH_JOIN}" if hash_join_hint else ""
    tref = table_ref or quote(table, d)
    rtref = ref_table_ref or quote(ref_table, d)
    as_kw = "" if d == "oracle" else "AS "
    return (
        f"SELECT COUNT(*) FROM ("
        f"SELECT DISTINCT {cols_csv} FROM {tref} WHERE {not_null}"
        f") {as_kw}c LEFT JOIN{hint} {rtref} {as_kw}p ON {join} WHERE {null_check}"
    )


def build_orphan_count(
    table: str,
    columns: list[str],
    ref_table: str,
    ref_columns: list[str],
    *,
    hash_join_hint: bool = False,
    dialect: str = "mysql",
    table_ref: str | None = None,
    ref_table_ref: str | None = None,
) -> str:
    d = (dialect or "mysql").lower()
    not_null = " AND ".join(f"c.{quote(col, d)} IS NOT NULL" for col in columns)
    join = " AND ".join(f"p.{quote(rc, d)} = c.{quote(col, d)}" for col, rc in zip(columns, ref_columns))
    null_check = f"p.{quote(ref_columns[0], d)} IS NULL"
    hint = "@{JOIN_METHOD=HASH_JOIN}" if hash_join_hint else ""
    tref = table_ref or quote(table, d)
    rtref = ref_table_ref or quote(ref_table, d)
    as_kw = "" if d == "oracle" else "AS "
    return (
        f"SELECT COUNT(*) FROM {tref} {as_kw}c "
        f"LEFT JOIN{hint} {rtref} {as_kw}p ON {join} "
        f"WHERE {not_null} AND {null_check}"
    )


def build_key_lookup(
    table: str,
    columns: list[str],
    pk: list[str],
    n_keys: int,
    *,
    dialect: str = "mysql",
    placeholder: str = "%s",
    table_ref: str | None = None,
) -> str:
    """SELECT cols FROM t WHERE pk IN (...)."""
    d = (dialect or "mysql").lower()
    tref = table_ref or quote(table, d)
    cols_sql = ", ".join(quote(c, d) for c in columns)

    def _ph(i: int) -> str:
        return f":p{i}" if placeholder == ":p" else placeholder

    if len(pk) == 1:
        phs = ", ".join(_ph(i) for i in range(n_keys))
        where = f"{quote(pk[0], d)} IN ({phs})"
    elif d in ("mssql", "tsql", "sqlserver"):
        # SQL Server does not support row-value IN ((a,b),(c,d))
        idx = 0
        ors = []
        for _ in range(n_keys):
            ands = []
            for c in pk:
                ands.append(f"{quote(c, d)} = {_ph(idx)}")
                idx += 1
            ors.append("(" + " AND ".join(ands) + ")")
        where = " OR ".join(ors)
    else:
        idx = 0
        tups = []
        for _ in range(n_keys):
            phs = []
            for _ in pk:
                phs.append(_ph(idx))
                idx += 1
            tups.append("(" + ", ".join(phs) + ")")
        where = f"({', '.join(quote(c, d) for c in pk)}) IN ({', '.join(tups)})"
    return f"SELECT {cols_sql} FROM {tref} WHERE {where}"
