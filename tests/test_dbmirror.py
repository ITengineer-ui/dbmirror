import sqlite3

import pytest

from dbmirror import cli, sync
from dbmirror.mirror import Mirror
from dbmirror.sources import Column, MSSQLSource, PythonDigestSource, TableInfo

BUCKET = 100


@pytest.fixture
def src():
    c = sqlite3.connect(":memory:")
    c.executescript("""
        CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT, amount REAL, created TEXT);
        CREATE TABLE settings (name TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE audit_log (at TEXT, message TEXT);
    """)
    c.executemany("INSERT INTO orders VALUES (?,?,?,?)",
                  [(i, f"cust{i % 37}", round(i * 1.25, 2), f"2026-01-{1 + i % 28:02d}") for i in range(1, 1001)])
    c.executemany("INSERT INTO settings VALUES (?,?)", [("currency", "EUR"), ("vat", "20")])
    c.executemany("INSERT INTO audit_log VALUES (?,?)", [("t1", "hello"), ("t2", "world")])
    c.commit()
    return c


@pytest.fixture
def dst():
    return sqlite3.connect(":memory:")


def rows(conn, table):
    return sorted(conn.execute(f'SELECT * FROM "{table}"').fetchall(), key=repr)


def setup(src, dst):
    s, m = PythonDigestSource(src), Mirror(dst)
    rep = sync.full(s, m, BUCKET)
    assert rep.errors == [] and rep.tables == 3 and rep.rows_copied == 1004
    return s, m


def test_full_copy_is_identical(src, dst):
    setup(src, dst)
    for t in ("orders", "settings", "audit_log"):
        assert rows(src, t) == rows(dst, t)


def test_no_changes_no_work(src, dst):
    s, m = setup(src, dst)
    rep = sync.reconcile(s, m, BUCKET)
    assert (rep.buckets_checked, rep.buckets_fixed, rep.rows_copied) == (11 + 2, 0, 0)


def test_one_changed_row_recopies_one_bucket(src, dst):
    s, m = setup(src, dst)
    src.execute("UPDATE orders SET amount = 999 WHERE id = 555")
    src.commit()
    rep = sync.reconcile(s, m, BUCKET)
    assert rep.buckets_fixed == 1 and rep.rows_copied == 100
    assert dst.execute("SELECT amount FROM orders WHERE id = 555").fetchone() == (999,)


def test_inserts_deletes_and_vanished_buckets(src, dst):
    s, m = setup(src, dst)
    src.execute("DELETE FROM orders WHERE id = 10")                 # row deleted
    src.execute("DELETE FROM orders WHERE id BETWEEN 900 AND 999")  # whole bucket 9 gone
    src.execute("INSERT INTO orders VALUES (5000, 'new', 1, '2026-02-01')")  # brand new bucket 50
    src.commit()
    rep = sync.reconcile(s, m, BUCKET)
    assert rows(src, "orders") == rows(dst, "orders")
    assert rep.buckets_fixed == 3  # bucket 0 (row 10), bucket 50 (new), bucket 9 (emptied)
    assert sync.reconcile(s, m, BUCKET).buckets_fixed == 0


def test_tampered_mirror_is_repaired(src, dst):
    s, m = setup(src, dst)
    dst.execute("DELETE FROM orders WHERE id = 42")
    dst.commit()
    assert sync.reconcile(s, m, BUCKET).buckets_fixed == 1
    assert rows(src, "orders") == rows(dst, "orders")


def test_keyless_tables_use_whole_table_digest(src, dst):
    s, m = setup(src, dst)
    src.execute("INSERT INTO audit_log VALUES ('t3', 'again')")
    src.execute("UPDATE settings SET value = '21' WHERE name = 'vat'")
    src.commit()
    rep = sync.reconcile(s, m, BUCKET)
    assert sorted(f.split(":")[0] for f in rep.fixes) == ["audit_log", "settings"]
    assert rows(src, "settings") == rows(dst, "settings")


def test_new_source_table_gets_copied(src, dst):
    s, m = setup(src, dst)
    src.execute("CREATE TABLE refunds (id INTEGER PRIMARY KEY, amount REAL)")
    src.execute("INSERT INTO refunds VALUES (1, 9.5)")
    src.commit()
    rep = sync.reconcile(s, m, BUCKET)
    assert any("refunds: not mirrored yet" in f for f in rep.fixes)
    assert rows(dst, "refunds") == [(1, 9.5)]


def test_failed_full_copy_leaves_old_table_intact(src, dst):
    s, m = setup(src, dst)
    t = next(t for t in s.tables() if t.name == "orders")

    def broken():
        yield from list(s.rows(t))[:50]
        raise ConnectionError("source went away")

    with pytest.raises(ConnectionError):
        m.load_full(t, broken())
    assert len(rows(dst, "orders")) == 1000


def test_one_broken_table_does_not_stop_others(src, dst, monkeypatch):
    s, m = setup(src, dst)
    src.execute("UPDATE settings SET value = 'USD' WHERE name = 'currency'")
    src.commit()
    real = s.digests
    monkeypatch.setattr(s, "digests", lambda t, b: (_ for _ in ()).throw(TimeoutError("slow")) if t.name == "orders"
                        else real(t, b))
    rep = sync.reconcile(s, m, BUCKET)
    assert any(e.startswith("orders: TimeoutError") for e in rep.errors)
    assert rows(src, "settings") == rows(dst, "settings")
    assert {r["tbl"]: r["error"] for r in m.state()}["orders"] == "slow"


def test_freshness(src, dst):
    s, m = setup(src, dst)
    assert sync.freshness(m) == (False, "never reconciled")
    sync.reconcile(s, m, BUCKET)
    ok, msg = sync.freshness(m)
    assert ok and "13 buckets checked, 0 fixed" in msg


def test_mssql_adapter_only_reads():
    seen = []

    class Cur:
        def execute(self, sql, params=()):
            seen.append(sql)
            self.sql = sql

        def fetchall(self):
            if "GROUP BY" in self.sql:
                return [(0, 2000, 12345), (1, 17, None)]
            return [(42, 99)]

    class Conn:
        def cursor(self):
            return Cur()

    s = MSSQLSource(Conn(), schema="sales")
    t = TableInfo("Orders", (Column("Id", "int"), Column("Total", "float")), "Id")
    assert s.digests(t, 2000) == {0: (2000, 12345), 1: (17, 0)}
    assert s.whole_digest(t) == (42, 99)
    assert all(q.lstrip().upper().startswith("SELECT") for q in seen)
    assert "CHECKSUM_AGG(BINARY_CHECKSUM(*))" in seen[0] and "[sales].[Orders]" in seen[0]


def test_cli_end_to_end(tmp_path, capsys):
    a, b = tmp_path / "src.db", tmp_path / "dst.db"
    c = sqlite3.connect(a)
    c.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)")
    c.executemany("INSERT INTO items VALUES (?,?)", [(i, f"item{i}") for i in range(1, 51)])
    c.commit()
    args = ["--source", f"sqlite:///{a}", "--target", f"sqlite:///{b}", "--bucket", "10"]  # absolute: sqlite:////tmp/..
    assert cli.main(["full", *args]) == 0
    c.execute("UPDATE items SET name='changed' WHERE id=7")
    c.commit()
    assert cli.main(["reconcile", *args]) == 0
    assert '"buckets_fixed": 1' in capsys.readouterr().out
    assert cli.main(["status", "--target", f"sqlite:///{b}"]) == 0
    assert sqlite3.connect(b).execute("SELECT name FROM items WHERE id=7").fetchone() == ("changed",)


def test_sqlite_urls_follow_the_usual_convention(tmp_path, monkeypatch):
    from urllib.parse import urlparse
    assert cli.sqlite_path(urlparse("sqlite:///mirror.db")) == "mirror.db"           # relative
    assert cli.sqlite_path(urlparse("sqlite:////var/lib/m.db")) == "/var/lib/m.db"   # absolute
    monkeypatch.chdir(tmp_path)
    sqlite3.connect("src.db").executescript(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1,'a');")
    assert cli.main(["full", "--source", "sqlite:///src.db", "--target", "sqlite:///dst.db"]) == 0
    assert (tmp_path / "dst.db").exists()
