"""The mirror side: where copies land, plus the bookkeeping that makes reconciliation cheap.

Bookkeeping tables (prefix ``_mirror_``):
* ``table_state``  - rows, last full copy, last verification, last error per table
* ``bucket_state`` - the source digest of every bucket *as it was when copied*
* ``runs``         - one line per full/reconcile run: what was checked and fixed

Full copies go through a staging table and are swapped in one transaction, so
readers never see a half-loaded table.
"""
from __future__ import annotations

import time
from dataclasses import dataclass

from .sources import TableInfo


@dataclass(frozen=True)
class Dialect:
    name: str
    ph: str                      # parameter placeholder
    types: dict[str, str]

    def q(self, ident: str) -> str:
        return '"' + ident.replace('"', '""') + '"'


SQLITE = Dialect("sqlite", "?", {"int": "INTEGER", "float": "REAL", "text": "TEXT", "bytes": "BLOB",
                                 "bool": "INTEGER", "datetime": "TEXT"})
POSTGRES = Dialect("postgres", "%s", {"int": "BIGINT", "float": "DOUBLE PRECISION", "text": "TEXT",
                                      "bytes": "BYTEA", "bool": "BOOLEAN", "datetime": "TIMESTAMP"})


class Mirror:
    def __init__(self, conn, dialect: Dialect = SQLITE, batch: int = 5000):
        self.conn, self.d, self.batch = conn, dialect, batch
        self._exec("""CREATE TABLE IF NOT EXISTS _mirror_table_state (
            tbl TEXT PRIMARY KEY, rows BIGINT, last_full DOUBLE PRECISION, last_verified DOUBLE PRECISION,
            last_fixed DOUBLE PRECISION, error TEXT)""")
        self._exec("""CREATE TABLE IF NOT EXISTS _mirror_bucket_state (
            tbl TEXT, bucket BIGINT, cnt BIGINT, digest TEXT, PRIMARY KEY (tbl, bucket))""")
        self._exec("""CREATE TABLE IF NOT EXISTS _mirror_runs (
            kind TEXT, started DOUBLE PRECISION, finished DOUBLE PRECISION, tables INTEGER, buckets_checked INTEGER,
            buckets_fixed INTEGER, fixes TEXT, errors TEXT)""")
        if self.d.name == "postgres":
            self._widen_timestamps()
        self.conn.commit()

    def _widen_timestamps(self) -> None:
        """Mirrors created by 1.0.0 kept epoch seconds in REAL: 4 bytes in PostgreSQL, i.e. 128-second steps."""
        old = self._exec("SELECT table_name, column_name FROM information_schema.columns "
                         "WHERE table_schema = current_schema() AND data_type = 'real' "
                         "AND table_name IN ('_mirror_table_state', '_mirror_runs')").fetchall()
        for table, column in old:
            self._exec(f"ALTER TABLE {self.d.q(table)} ALTER COLUMN {self.d.q(column)} TYPE DOUBLE PRECISION")

    # ------------------------------------------------------------------ low level
    def _exec(self, sql: str, params=()):
        cur = self.conn.cursor()
        if params:
            cur.execute(sql.replace("?", self.d.ph), params)
        else:
            # no parameters: don't let the driver parse the query, or the modulo
            # operator in counts() would be taken for a "%s"-style placeholder
            cur.execute(sql)
        return cur

    def _insert(self, table: str, columns: list[str], rows) -> int:
        cols = ", ".join(self.d.q(c) for c in columns)
        marks = ", ".join([self.d.ph] * len(columns))
        sql = f"INSERT INTO {self.d.q(table)} ({cols}) VALUES ({marks})"
        cur, n, chunk = self.conn.cursor(), 0, []
        for row in rows:
            chunk.append(tuple(row))
            if len(chunk) >= self.batch:
                cur.executemany(sql, chunk)
                n, chunk = n + len(chunk), []
        if chunk:
            cur.executemany(sql, chunk)
            n += len(chunk)
        return n

    def _create(self, name: str, t: TableInfo) -> None:
        cols = ", ".join(f"{self.d.q(c.name)} {self.d.types[c.kind]}" for c in t.columns)
        self._exec(f"CREATE TABLE {self.d.q(name)} ({cols})")
        if t.key:
            self._exec(f"CREATE INDEX {self.d.q('ix_' + name + '_key')} ON {self.d.q(name)} ({self.d.q(t.key)})")

    # ------------------------------------------------------------------ operations
    def load_full(self, t: TableInfo, rows) -> int:
        stage = f"_stage_{t.name}"
        try:
            self._exec(f"DROP TABLE IF EXISTS {self.d.q(stage)}")
            self._create(stage, t)
            n = self._insert(stage, t.column_names, rows)
            if self.d.name == "sqlite":
                # Python's sqlite3 doesn't open a transaction for DDL by itself; without an
                # explicit BEGIN the DROP and the RENAME below would be two separate commits.
                self.conn.commit()
                self._exec("BEGIN")
            self._exec(f"DROP TABLE IF EXISTS {self.d.q(t.name)}")
            self._exec(f"ALTER TABLE {self.d.q(stage)} RENAME TO {self.d.q(t.name)}")
            if t.key:  # keep the index name stable after the rename
                self._exec(f"DROP INDEX IF EXISTS {self.d.q('ix_' + stage + '_key')}")
                self._exec(f"CREATE INDEX IF NOT EXISTS {self.d.q('ix_' + t.name + '_key')} "
                           f"ON {self.d.q(t.name)} ({self.d.q(t.key)})")
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return n

    def replace_range(self, t: TableInfo, lo: int, hi: int, rows) -> int:
        try:
            self._exec(f"DELETE FROM {self.d.q(t.name)} WHERE {self.d.q(t.key)} >= ? AND {self.d.q(t.key)} < ?",
                       (lo, hi))
            n = self._insert(t.name, t.column_names, rows)
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return n

    def counts(self, t: TableInfo, bucket: int) -> dict[int, int]:
        k, b = self.d.q(t.key), int(bucket)  # literal, not a parameter: GROUP BY must match the SELECT expression
        expr = f"({k} - ({k} % {b})) / {b}"
        rows = self._exec(f"SELECT {expr}, COUNT(*) FROM {self.d.q(t.name)} GROUP BY {expr}").fetchall()
        return {int(b): n for b, n in rows}

    def exists(self, table: str) -> bool:
        try:
            self._exec(f"SELECT 1 FROM {self.d.q(table)} WHERE 1=0")
            return True
        except Exception:
            self.conn.rollback()
            return False

    # ------------------------------------------------------------------ bookkeeping
    def saved_digests(self, table: str) -> dict[int, tuple[int, str]]:
        rows = self._exec("SELECT bucket, cnt, digest FROM _mirror_bucket_state WHERE tbl = ?", (table,)).fetchall()
        return {int(b): (int(c), d) for b, c, d in rows}

    def save_digests(self, table: str, digests: dict[int, tuple[int, int]], replace_all: bool = False) -> None:
        if replace_all:
            self._exec("DELETE FROM _mirror_bucket_state WHERE tbl = ?", (table,))
        for b, (cnt, dig) in digests.items():
            self._exec("DELETE FROM _mirror_bucket_state WHERE tbl = ? AND bucket = ?", (table, b))
            self._exec("INSERT INTO _mirror_bucket_state VALUES (?, ?, ?, ?)", (table, b, cnt, str(dig)))
        self.conn.commit()

    def drop_digests(self, table: str, buckets) -> None:
        for b in buckets:
            self._exec("DELETE FROM _mirror_bucket_state WHERE tbl = ? AND bucket = ?", (table, b))
        self.conn.commit()

    def set_state(self, table: str, **fields) -> None:
        cur = self._exec("SELECT 1 FROM _mirror_table_state WHERE tbl = ?", (table,)).fetchone()
        if cur is None:
            self._exec("INSERT INTO _mirror_table_state (tbl) VALUES (?)", (table,))
        for k, v in fields.items():
            self._exec(f"UPDATE _mirror_table_state SET {k} = ? WHERE tbl = ?", (v, table))
        self.conn.commit()

    def state(self) -> list[dict]:
        cols = ["tbl", "rows", "last_full", "last_verified", "last_fixed", "error"]
        rows = self._exec(f"SELECT {', '.join(cols)} FROM _mirror_table_state ORDER BY tbl").fetchall()
        return [dict(zip(cols, r, strict=True)) for r in rows]

    def log_run(self, kind: str, started: float, **f) -> None:
        self._exec("INSERT INTO _mirror_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                   (kind, started, time.time(), f.get("tables", 0), f.get("buckets_checked", 0),
                    f.get("buckets_fixed", 0), f.get("fixes", ""), f.get("errors", "")))
        self.conn.commit()

    def last_run(self, kind: str) -> dict | None:
        r = self._exec("SELECT finished, buckets_checked, buckets_fixed, errors FROM _mirror_runs "
                       "WHERE kind = ? ORDER BY finished DESC LIMIT 1", (kind,)).fetchone()
        return None if r is None else dict(zip(["finished", "checked", "fixed", "errors"], r, strict=True))
