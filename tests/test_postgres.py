"""Same scenario against a real PostgreSQL mirror. Runs when DBMIRROR_PG_DSN is set (CI provides one)."""
import os
import sqlite3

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
