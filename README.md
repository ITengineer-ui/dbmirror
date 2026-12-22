[Русская версия](README.ru.md)

# dbmirror — a fresh read-only copy of an operational database, cheaply

Reports, dashboards and AI agents all want to query the operational database (a hotel PMS, a POS,
an ERP). Letting them hit the production SQL Server directly means slow queries during check-in
rush, accidental locks, and credentials sprinkled across a dozen scripts. The usual alternative —
CDC or replication — needs privileges and licences you often don't have on a vendor's system.

![Full copy, three edits in the source, reconcile re-copies 3 of 13 buckets](docs/dbmirror.png)

*Full copy, three edits in the source, reconcile re-copies 3 of 13 buckets.*

`dbmirror` needs only **SELECT** on the source. It keeps a PostgreSQL (or SQLite) mirror fresh by
comparing **checksums of key ranges** every few minutes and re-copying only what changed.

```
SQL Server (vendor system, SELECT only) ──▶ dbmirror ──▶ PostgreSQL mirror ◀── reports, agents, BI
           every 5 min: COUNT + CHECKSUM per key bucket          nightly: full copy, atomic swap
```

## How it works

**Full copy (nightly).** Each table is loaded into a staging table and swapped in with
`DROP` + `RENAME` in one transaction — readers never see a half-loaded table.

**Reconcile (every few minutes).** Rows are grouped into *buckets* by integer primary key
(`key // 2000`). For each bucket the source returns `(row count, checksum)` — on SQL Server in a
single `GROUP BY` query using `CHECKSUM_AGG(BINARY_CHECKSUM(*))`, so hundreds of tables take
seconds. A bucket is re-copied when

- its checksum differs from the one saved when it was last copied (changed / inserted / deleted rows), or
- the mirror's row count for it differs from the source (someone tampered with the mirror);

buckets that disappeared from the source are emptied. Tables without an integer key are compared
with one whole-table checksum and re-copied on mismatch.

**Ordering that matters.** Checksums are taken *before* rows are copied. If a row changes in
between, the saved checksum is stale, the next run sees a mismatch and re-copies the bucket — one
extra bucket of work, never a silently missed change.

**Bookkeeping in the mirror:** `_mirror_table_state` (rows, last full copy, last verification,
last error per table), `_mirror_bucket_state`, and `_mirror_runs` (what each run checked and fixed).
`dbmirror status` turns that into an exit code for monitoring.

**Known limits** (documented, not hidden): `BINARY_CHECKSUM` ignores `text/ntext/image` columns
and, like any checksum, can in theory miss changes that cancel out — which is why the nightly full
copy stays. Keys are assumed non-negative.

## Use

```bash
pip install -e ".[mssql,postgres]"

dbmirror full      --source "mssql://reader:***@pms-host:1433/Hotel?schema=dbo" \
                   --target "postgresql://mirror:***@127.0.0.1:5432/mirror"
dbmirror reconcile --source ... --target ...     # cron: */5 * * * *
dbmirror status    --target ...                  # "OK  reconciled 41s ago: 9412 buckets checked, 3 fixed"
```

Credentials can come from `DBMIRROR_SOURCE` / `DBMIRROR_TARGET` instead of the command line.

## Tests

```bash
pip install -e ".[dev]" && pytest -q
```

13 tests on SQLite: identical full copy; no work when nothing changed; one changed row → exactly
one bucket; inserts, deletes and vanished buckets; a tampered mirror is repaired; key-less tables;
new tables picked up; a full copy that fails mid-way leaves the old table intact; one broken table
doesn't stop the others; freshness; the SQL Server adapter only ever issues `SELECT`; the CLI end to end, including relative `sqlite:///file.db` URLs.
One more test runs the same scenario against PostgreSQL when `DBMIRROR_PG_DSN` is set — CI starts
a Postgres service for it.

## Docker

Multi-arch images (amd64 + arm64) are built by GitHub Actions on every `v*` tag and published to GitHub Container Registry:

```bash
docker run --rm -e DBMIRROR_SOURCE=mssql://... -e DBMIRROR_TARGET=postgresql://... ghcr.io/itengineer-ui/dbmirror reconcile
```

Runs the CLI with SQL Server and PostgreSQL drivers; schedule `reconcile` with cron or a Kubernetes CronJob. The process runs as a non-root user.

## License

MIT
