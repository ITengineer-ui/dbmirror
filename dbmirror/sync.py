"""Full copy and bucket reconciliation.

Reconciliation, per table with an integer key:

1. ask the source for ``(count, digest)`` of every bucket (one query on SQL Server);
2. compare with the digests saved when each bucket was last copied, and with
   the row counts actually present in the mirror;
3. re-copy only the buckets that differ (new, changed or deleted rows), and
   drop buckets that no longer exist in the source.

Ordering detail that matters: digests are taken *before* rows are copied.
If a row changes in between, the saved digest is stale, the next run sees a
mismatch and re-copies - one extra bucket, never a silently missed change.
Tables without an integer key are compared with a single digest and
re-copied whole on mismatch.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

from .mirror import Mirror
from .sources import TableInfo


@dataclass
class Report:
    kind: str
    tables: int = 0
    buckets_checked: int = 0
    buckets_fixed: int = 0
    rows_copied: int = 0
    fixes: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


def _pick(source, only: list[str] | None) -> list[TableInfo]:
    tables = source.tables()
    return [t for t in tables if not only or t.name in only]


def full(source, mirror: Mirror, bucket: int = 2000, only: list[str] | None = None) -> Report:
    rep, started = Report("full"), time.time()
    for t in _pick(source, only):
        try:
            digests = source.digests(t, bucket) if t.key else {-1: source.whole_digest(t)}
            n = mirror.load_full(t, source.rows(t))
            mirror.save_digests(t.name, digests, replace_all=True)
            mirror.set_state(t.name, rows=n, last_full=time.time(), last_verified=time.time(), error=None)
            rep.tables += 1
            rep.rows_copied += n
        except Exception as e:  # one broken table must not stop the others
            rep.errors.append(f"{t.name}: {type(e).__name__}: {e}")
            mirror.set_state(t.name, error=str(e)[:500])
    mirror.log_run("full", started, tables=rep.tables, errors="; ".join(rep.errors))
    return rep


def reconcile(source, mirror: Mirror, bucket: int = 2000, only: list[str] | None = None) -> Report:
    rep, started = Report("reconcile"), time.time()
    for t in _pick(source, only):
        try:
            if not mirror.exists(t.name):
                rep.fixes.append(f"{t.name}: not mirrored yet -> full copy")
                sub = full(source, mirror, bucket, [t.name])
                rep.errors += sub.errors
                rep.rows_copied += sub.rows_copied
                continue
            _reconcile_table(source, mirror, t, bucket, rep)
            rep.tables += 1
        except Exception as e:
            rep.errors.append(f"{t.name}: {type(e).__name__}: {e}")
            mirror.set_state(t.name, error=str(e)[:500])
    mirror.log_run("reconcile", started, tables=rep.tables, buckets_checked=rep.buckets_checked,
                   buckets_fixed=rep.buckets_fixed, fixes="; ".join(rep.fixes)[:4000],
                   errors="; ".join(rep.errors))
    return rep


def _reconcile_table(source, mirror: Mirror, t: TableInfo, bucket: int, rep: Report) -> None:
    saved = mirror.saved_digests(t.name)
    if t.key is None:
        cnt, dig = source.whole_digest(t)
        rep.buckets_checked += 1
        if saved.get(-1) != (cnt, str(dig)):
            n = mirror.load_full(t, source.rows(t))
            mirror.save_digests(t.name, {-1: (cnt, dig)}, replace_all=True)
            rep.buckets_fixed += 1
            rep.rows_copied += n
            rep.fixes.append(f"{t.name}: whole table re-copied ({n} rows)")
            mirror.set_state(t.name, rows=n, last_fixed=time.time())
        mirror.set_state(t.name, last_verified=time.time(), error=None)
        return

    now = source.digests(t, bucket)
    counts = mirror.counts(t, bucket)
    rep.buckets_checked += len(now)
    stale = [b for b, (cnt, dig) in now.items() if saved.get(b) != (cnt, str(dig)) or counts.get(b, 0) != cnt]
    gone = [b for b in set(saved) | set(counts) if b not in now]
    for b in sorted(stale):
        n = mirror.replace_range(t, b * bucket, (b + 1) * bucket, source.rows(t, b * bucket, (b + 1) * bucket))
        rep.rows_copied += n
    if stale:
        mirror.save_digests(t.name, {b: now[b] for b in stale})
    for b in sorted(gone):
        mirror.replace_range(t, b * bucket, (b + 1) * bucket, [])
    if gone:
        mirror.drop_digests(t.name, gone)
    fixed = len(stale) + len(gone)
    if fixed:
        rep.buckets_fixed += fixed
        rep.fixes.append(f"{t.name}: {len(stale)} bucket(s) re-copied, {len(gone)} emptied")
        mirror.set_state(t.name, rows=sum(c for c, _ in now.values()), last_fixed=time.time())
    mirror.set_state(t.name, last_verified=time.time(), error=None)


def freshness(mirror: Mirror, max_age_s: float = 900) -> tuple[bool, str]:
    """For monitoring: is the last reconcile recent and clean?"""
    last = mirror.last_run("reconcile")
    if last is None:
        return False, "never reconciled"
    age = time.time() - last["finished"]
    if age > max_age_s:
        return False, f"last reconcile {age / 60:.0f} min ago"
    if last["errors"]:
        return False, f"last reconcile had errors: {last['errors'][:200]}"
    return True, f"reconciled {age:.0f}s ago: {last['checked']} buckets checked, {last['fixed']} fixed"
