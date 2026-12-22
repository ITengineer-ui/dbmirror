"""Same scenario against a real PostgreSQL mirror. Runs when DBMIRROR_PG_DSN is set (CI provides one)."""
import os
import sqlite3
import time

import pytest

from dbmirror import sync
from dbmirror.mirror import POSTGRES, Mirror
from dbmirror.sources import PythonDigestSource

DSN = os.environ.get("DBMIRROR_PG_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set DBMIRROR_PG_DSN to run against PostgreSQL")


def test_postgres_mirror_roundtrip():
    psycopg = pytest.importorskip("psycopg")
    src = sqlite3.connect(":memory:")
    src.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, amount REAL)")
    src.executemany("INSERT INTO orders VALUES (?,?,?)", [(i, f"c{i % 7}", i * 1.5) for i in range(1, 501)])
    src.commit()
    with psycopg.connect(DSN) as pg:
        pg.execute("DROP TABLE IF EXISTS orders, _mirror_table_state, _mirror_bucket_state, _mirror_runs")
        pg.commit()
        s, m = PythonDigestSource(src), Mirror(pg, POSTGRES)
        assert sync.full(s, m, 100).errors == []
        src.execute("UPDATE orders SET amount = -1 WHERE id = 250")
        src.execute("DELETE FROM orders WHERE id > 450")
        src.commit()
        rep = sync.reconcile(s, m, 100)
        assert rep.errors == [] and rep.buckets_fixed == 3  # 2 (row 250), 4 (trimmed), 5 (emptied)
        got = sorted(pg.execute("SELECT id, customer, amount FROM orders").fetchall())
        assert got == sorted(src.execute("SELECT * FROM orders").fetchall())
        assert sync.reconcile(s, m, 100).buckets_fixed == 0

def test_timestamps_keep_seconds_and_old_mirrors_are_upgraded():
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(DSN) as pg:
        pg.execute("DROP TABLE IF EXISTS _mirror_table_state, _mirror_bucket_state, _mirror_runs")
        # the bookkeeping tables exactly as 1.0.0 created them
        pg.execute("CREATE TABLE _mirror_table_state (tbl TEXT PRIMARY KEY, rows BIGINT, last_full REAL, "
                   "last_verified REAL, last_fixed REAL, error TEXT)")
        pg.execute("CREATE TABLE _mirror_runs (kind TEXT, started REAL, finished REAL, tables INTEGER, "
                   "buckets_checked INTEGER, buckets_fixed INTEGER, fixes TEXT, errors TEXT)")
        pg.execute("INSERT INTO _mirror_runs VALUES ('reconcile', 1000, 1000, 1, 1, 0, '', '')")
        pg.commit()
        m = Mirror(pg, POSTGRES)
        assert m.last_run("reconcile")["finished"] == 1000          # history survives the upgrade
        before = time.time()
        m.log_run("reconcile", before)
        assert before <= m.last_run("reconcile")["finished"] <= time.time()
        m.set_state("orders", last_full=before)
        assert m.state()[0]["last_full"] == before
