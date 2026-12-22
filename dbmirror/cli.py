"""dbmirror full | reconcile | status

    dbmirror full      --source mssql://reader:pw@host:1433/Sales?schema=dbo --target postgresql://u:pw@127.0.0.1/mirror
    dbmirror reconcile --source ... --target ...          # from cron every 5 minutes
    dbmirror status    --target ...                       # exit code 0 = fresh and clean

Credentials can come from the environment instead: DBMIRROR_SOURCE / DBMIRROR_TARGET.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from urllib.parse import parse_qs, unquote, urlparse

from . import sync
from .mirror import POSTGRES, SQLITE, Mirror
from .sources import MSSQLSource, PythonDigestSource


def sqlite_path(u) -> str:
    """SQLAlchemy convention: sqlite:///rel/path.db is relative, sqlite:////abs/path.db is absolute."""
    return u.path[1:] if u.path.startswith("/") else (u.path or ":memory:")


def open_source(url: str):
    u = urlparse(url)
    if u.scheme == "sqlite":
        return PythonDigestSource(sqlite3.connect(sqlite_path(u)))
    if u.scheme == "mssql":
        import pymssql  # optional dependency
        conn = pymssql.connect(server=u.hostname, port=u.port or 1433, user=unquote(u.username or ""),
                               password=unquote(u.password or ""), database=u.path.lstrip("/"), login_timeout=15)
        schema = parse_qs(u.query).get("schema", ["dbo"])[0]
        return MSSQLSource(conn, schema)
    raise SystemExit(f"unsupported source {u.scheme!r} (sqlite, mssql)")


def open_mirror(url: str) -> Mirror:
    u = urlparse(url)
    if u.scheme == "sqlite":
        return Mirror(sqlite3.connect(sqlite_path(u)), SQLITE)
    if u.scheme in ("postgres", "postgresql"):
        import psycopg  # optional dependency
        return Mirror(psycopg.connect(url), POSTGRES)
    raise SystemExit(f"unsupported target {u.scheme!r} (sqlite, postgresql)")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="dbmirror")
    ap.add_argument("command", choices=["full", "reconcile", "status"])
    ap.add_argument("--source", default=os.environ.get("DBMIRROR_SOURCE"))
    ap.add_argument("--target", default=os.environ.get("DBMIRROR_TARGET"))
    ap.add_argument("--bucket", type=int, default=2000)
    ap.add_argument("--only", nargs="*", help="limit to these tables")
    ap.add_argument("--max-age", type=float, default=900, help="status: seconds since last reconcile")
    a = ap.parse_args(argv)
    if not a.target or (a.command != "status" and not a.source):
        ap.error("--source and --target are required (or DBMIRROR_SOURCE / DBMIRROR_TARGET)")

    mirror = open_mirror(a.target)
    if a.command == "status":
        ok, msg = sync.freshness(mirror, a.max_age)
        print(("OK  " if ok else "STALE ") + msg)
        return 0 if ok else 1
    fn = sync.full if a.command == "full" else sync.reconcile
    rep = fn(open_source(a.source), mirror, a.bucket, a.only)
    print(json.dumps(rep.__dict__, indent=2, ensure_ascii=False))
    return 1 if rep.errors else 0


if __name__ == "__main__":
    sys.exit(main())
