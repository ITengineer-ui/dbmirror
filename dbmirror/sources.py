"""Source adapters: read schema, rows and per-bucket digests from the system of record.

A *bucket* is a range of the integer primary key: ``key // bucket_size``.
For each bucket the source reports ``(row_count, digest)``. Two adapters:

* ``PythonDigestSource`` (any DB-API connection, here SQLite): streams the rows
  and hashes them client-side. Portable, exact, fine up to a few million rows.
* ``MSSQLSource``: lets the server do it in one round-trip per table with
  ``COUNT(*)`` and ``CHECKSUM_AGG(BINARY_CHECKSUM(*))`` grouped by bucket - a
  few seconds for hundreds of tables. ``BINARY_CHECKSUM`` ignores
  text/ntext/image columns and can in theory miss mutually cancelling edits,
  which is why a nightly full copy stays in the schedule.

Digests are only ever compared with digests from the *same* adapter.
"""
from __future__ import annotations

import hashlib
from collections.abc import Iterator
from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    name: str
    kind: str  # int | float | text | bytes | bool | datetime


@dataclass(frozen=True)
class TableInfo:
    name: str
    columns: tuple[Column, ...]
    key: str | None  # single integer primary key, or None -> whole-table digest

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]


def _kind(declared: str) -> str:
    t = (declared or "").lower()
    if "int" in t:
        return "int"
    if any(x in t for x in ("real", "float", "double", "numeric", "decimal", "money")):
        return "float"
    if any(x in t for x in ("blob", "binary", "image")):
        return "bytes"
    if "bit" in t or "bool" in t:
        return "bool"
    if "date" in t or "time" in t:
        return "datetime"
    return "text"


def row_digest(row) -> int:
    return int.from_bytes(hashlib.blake2b(repr(tuple(row)).encode(), digest_size=8).digest(), "big")


class PythonDigestSource:
    def __init__(self, conn):
        self.conn = conn

    def tables(self) -> list[TableInfo]:
        names = [r[0] for r in self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")]
        out = []
        for n in names:
            cols = self.conn.execute(f'PRAGMA table_info("{n}")').fetchall()
            pk = [c for c in cols if c[5]]
            key = pk[0][1] if len(pk) == 1 and _kind(pk[0][2]) == "int" else None
            out.append(TableInfo(n, tuple(Column(c[1], _kind(c[2])) for c in cols), key))
        return out

    def rows(self, t: TableInfo, lo: int | None = None, hi: int | None = None) -> Iterator[tuple]:
        cols = ", ".join(f'"{c}"' for c in t.column_names)
        if lo is None:
            yield from self.conn.execute(f'SELECT {cols} FROM "{t.name}"')
        else:
            yield from self.conn.execute(
                f'SELECT {cols} FROM "{t.name}" WHERE "{t.key}" >= ? AND "{t.key}" < ?', (lo, hi))

    def digests(self, t: TableInfo, bucket: int) -> dict[int, tuple[int, int]]:
        out: dict[int, list[int]] = {}
        k = t.column_names.index(t.key)
        for row in self.rows(t):
            b = row[k] // bucket
            cnt, dig = out.get(b, (0, 0))
            out[b] = (cnt + 1, (dig + row_digest(row)) % 2**64)  # order-independent
        return out

    def whole_digest(self, t: TableInfo) -> tuple[int, int]:
        cnt = dig = 0
        for row in self.rows(t):
            cnt, dig = cnt + 1, (dig + row_digest(row)) % 2**64
        return cnt, dig


class MSSQLSource:
    """SQL Server via pymssql. Read-only: issues SELECTs only."""

    def __init__(self, conn, schema: str = "dbo", exclude: tuple[str, ...] = ("Log_%", "%Temp", "Queue%")):
        self.conn, self.schema, self.exclude = conn, schema, exclude

    def _q(self, sql: str, params=()) -> list[tuple]:
        cur = self.conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()

    def tables(self) -> list[TableInfo]:
        excl = " ".join(f"AND t.TABLE_NAME NOT LIKE '{p}'" for p in self.exclude)
        names = [r[0] for r in self._q(
            f"SELECT t.TABLE_NAME FROM INFORMATION_SCHEMA.TABLES t WHERE t.TABLE_SCHEMA=%s "
            f"AND t.TABLE_TYPE='BASE TABLE' {excl} ORDER BY t.TABLE_NAME", (self.schema,))]
        out = []
        for n in names:
            cols = self._q("SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
                           "WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION", (self.schema, n))
            pk = self._q(
                "SELECT k.COLUMN_NAME, c.DATA_TYPE FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc "
                "JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k ON k.CONSTRAINT_NAME=tc.CONSTRAINT_NAME "
                "JOIN INFORMATION_SCHEMA.COLUMNS c ON c.TABLE_NAME=k.TABLE_NAME AND c.COLUMN_NAME=k.COLUMN_NAME "
                "WHERE tc.CONSTRAINT_TYPE='PRIMARY KEY' AND tc.TABLE_SCHEMA=%s AND tc.TABLE_NAME=%s", (self.schema, n))
            key = pk[0][0] if len(pk) == 1 and _kind(pk[0][1]) == "int" else None
            out.append(TableInfo(n, tuple(Column(c, _kind(d)) for c, d in cols), key))
        return out

    def rows(self, t: TableInfo, lo: int | None = None, hi: int | None = None):
        cols = ", ".join(f"[{c}]" for c in t.column_names)
        sql = f"SELECT {cols} FROM [{self.schema}].[{t.name}] WITH (NOLOCK)"
        if lo is None:
            return iter(self._q(sql))
        return iter(self._q(sql + f" WHERE [{t.key}] >= %s AND [{t.key}] < %s", (lo, hi)))

    def digests(self, t: TableInfo, bucket: int) -> dict[int, tuple[int, int]]:
        sql = (f"SELECT [{t.key}] / {int(bucket)} AS b, COUNT(*), CHECKSUM_AGG(BINARY_CHECKSUM(*)) "
               f"FROM [{self.schema}].[{t.name}] WITH (NOLOCK) GROUP BY [{t.key}] / {int(bucket)}")
        return {b: (n, d or 0) for b, n, d in self._q(sql)}

    def whole_digest(self, t: TableInfo) -> tuple[int, int]:
        n, d = self._q(f"SELECT COUNT(*), CHECKSUM_AGG(BINARY_CHECKSUM(*)) "
                       f"FROM [{self.schema}].[{t.name}] WITH (NOLOCK)")[0]
        return n, d or 0
