"""Replay an Odoo SQL corpus and compare what servers answer.

With --cand, every statement runs first on the reference server (stock
PostgreSQL 16) and then on the candidate (the DuckDB-backed server), each in
its own copy of the original session, and the two answers are compared:
command tag, row count, rows and SQLSTATE. Without --cand, the reference's
answers are compared with the errors recorded in the corpus, which checks
that the corpus replays faithfully.

Both servers start from an empty database created the way Odoo creates one,
so the corpus has to come from a capture that started from an empty
database too (capture.py does that).

Needs psycopg2, the driver Odoo itself uses (it is in Odoo's requirements).

Usage:
    python3 replay.py CORPUS --ref "host=/tmp/ref/sock port=5499" \
        [--cand "host=/tmp/cand/sock port=5498"] --db replay \
        [--report report.json] [--max-diffs 100] [--strict-time]
"""

from __future__ import annotations

import argparse
import collections
import datetime
import decimal
import json
import re
import sys
import time
import uuid
from pathlib import Path

import psycopg2
import psycopg2.extensions
import psycopg2.extras

sys.path.insert(0, str(Path(__file__).resolve().parent))
import corpus  # noqa: E402

# Keep numeric and json values as the server's text, so nothing is rounded
# or reordered on the way.
psycopg2.extensions.register_type(psycopg2.extensions.new_type(
    psycopg2.extensions.DECIMAL.values, "DECIMAL_TEXT", lambda v, c: v))
psycopg2.extras.register_default_json(globally=True, loads=lambda s: s)
psycopg2.extras.register_default_jsonb(globally=True, loads=lambda s: s)

# Types whose values depend on when the statement ran.
TIME_OIDS = {1083, 1114, 1184, 1266, 1186}  # time, timestamp, timestamptz, timetz, interval

VOLATILE = re.compile(
    r"\b(now|clock_timestamp|statement_timestamp|transaction_timestamp|timeofday|"
    r"pg_backend_pid|txid_\w+|pg_current_\w+|pg_snapshot_\w+|random|gen_random_uuid|version|"
    r"pg_postmaster_start_time|inet_server_addr|inet_server_port|pg_database_size|"
    r"pg_relation_size|pg_total_relation_size|pg_stat_\w+|pg_locks)\s*\(|"
    r"\bpg_stat_activity\b|\bpg_locks\b|\bCURRENT_TIMESTAMP\b|\bLOCALTIMESTAMP\b|\bCURRENT_TIME\b",
    re.IGNORECASE,
)
ORDER_BY = re.compile(r"\bORDER\s+BY\b", re.IGNORECASE)


def norm_value(v) -> object:
    if v is None:
        return None
    if isinstance(v, (bytes, memoryview, bytearray)):
        return "\\x" + bytes(v).hex()
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, datetime.timedelta):
        return str(v)
    if isinstance(v, (decimal.Decimal, uuid.UUID)):
        return str(v)
    if isinstance(v, list):
        return [norm_value(x) for x in v]
    if isinstance(v, float):
        return repr(v)
    return v


class Answer:
    __slots__ = ("tag", "rowcount", "cols", "types", "rows", "err", "msg", "ms")

    def __init__(self):
        self.tag = None
        self.rowcount = None
        self.cols = None
        self.types = None
        self.rows = None
        self.err = None
        self.msg = None
        self.ms = 0.0

    def brief(self, max_rows: int = 5) -> dict:
        return {
            "tag": self.tag, "rowcount": self.rowcount, "cols": self.cols,
            "rows": None if self.rows is None else self.rows[:max_rows],
            "nrows": None if self.rows is None else len(self.rows),
            "err": self.err, "msg": self.msg,
        }


class Target:
    """One server. Keeps one connection per corpus session."""

    def __init__(self, name: str, dsn: str, db: str, lock_timeout_ms: int, max_rows: int):
        self.name = name
        self.dsn = dsn
        self.db = db
        self.lock_timeout_ms = lock_timeout_ms
        self.max_rows = max_rows
        self.conns: dict[str, psycopg2.extensions.connection] = {}

    def recreate_db(self) -> None:
        conn = psycopg2.connect(self.dsn + " dbname=postgres")
        conn.autocommit = True
        with conn.cursor() as cr:
            cr.execute(f'DROP DATABASE IF EXISTS "{self.db}" WITH (FORCE)')
            cr.execute(f'CREATE DATABASE "{self.db}" ENCODING \'unicode\' LC_COLLATE \'C\' TEMPLATE template0')
        conn.close()

    def conn(self, session: str, app: str) -> psycopg2.extensions.connection:
        c = self.conns.get(session)
        if c is None or c.closed:
            c = psycopg2.connect(self.dsn + f" dbname={self.db}", application_name=(app or "replay")[:63])
            c.autocommit = True  # the corpus carries its own BEGIN/COMMIT
            with c.cursor() as cr:
                cr.execute("SET lock_timeout = %s", (self.lock_timeout_ms,))
            c.notices = collections.deque(maxlen=10)
            self.conns[session] = c
        return c

    def run(self, ev: dict) -> Answer:
        a = Answer()
        c = self.conn(ev["s"], ev.get("app", ""))
        t0 = time.perf_counter()
        try:
            with c.cursor() as cr:
                cr.execute(ev["sql"])
                a.tag = cr.statusmessage
                a.rowcount = cr.rowcount
                if cr.description is not None:
                    a.cols = [d.name for d in cr.description]
                    a.types = [d.type_code for d in cr.description]
                    rows = cr.fetchmany(self.max_rows + 1)
                    a.rows = [[norm_value(v) for v in r] for r in rows]
        except psycopg2.Error as e:
            a.err = e.pgcode or "CONN"
            a.msg = (e.pgerror or str(e)).strip().splitlines()[0] if (e.pgerror or str(e)) else ""
            if c.closed:
                self.conns.pop(ev["s"], None)
        a.ms = (time.perf_counter() - t0) * 1000
        return a

    def close(self) -> None:
        for c in self.conns.values():
            try:
                c.close()
            except Exception:
                pass
        self.conns.clear()


def mask_time(ans: Answer) -> list | None:
    if ans.rows is None:
        return None
    idx = [i for i, t in enumerate(ans.types or []) if t in TIME_OIDS]
    if not idx:
        return ans.rows
    out = []
    for r in ans.rows:
        r = list(r)
        for i in idx:
            r[i] = None if r[i] is None else "<time>"
        out.append(r)
    return out


def compare(ev: dict, ref: Answer, cand: Answer, strict_time: bool) -> str | None:
    """Return a difference category, or None when the answers match."""
    if ref.err or cand.err:
        if ref.err == cand.err:
            return None
        if ref.err and cand.err:
            return "error_code"
        return "error_only_ref" if ref.err else "error_only_cand"
    if (ref.tag or "").split(" ")[0] != (cand.tag or "").split(" ")[0]:
        return "tag"
    if ref.rowcount != cand.rowcount:
        return "rowcount"
    if VOLATILE.search(ev["sql"]):
        return None
    if ref.cols != cand.cols:
        return "columns"
    rr = ref.rows if strict_time else mask_time(ref)
    cr = cand.rows if strict_time else mask_time(cand)
    if rr == cr:
        return None
    if rr is not None and cr is not None:
        key = lambda r: json.dumps(r, default=str)  # noqa: E731
        if sorted(rr, key=key) == sorted(cr, key=key):
            # Same rows in another order. Without ORDER BY any order is
            # right. With ORDER BY, rows that tie on the sort keys may come
            # in any order too (PostgreSQL itself varies between runs), and
            # the replay can't tell a tie from a wrong sort, so this is
            # reported apart and fails the run only with --strict-order.
            return "order_only" if ORDER_BY.search(ev["sql"]) else None
    return "rows"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("corpus", type=Path)
    p.add_argument("--ref", required=True, help="libpq connection string of the reference server, without dbname")
    p.add_argument("--cand", help="libpq connection string of the candidate server, without dbname")
    p.add_argument("--db", default="replay", help="database to (re)create on each server")
    p.add_argument("--keep-db", action="store_true", help="replay into the existing database instead of recreating it")
    p.add_argument("--report", type=Path, help="write a JSON report here")
    p.add_argument("--max-diffs", type=int, default=200, help="details kept for at most this many differences")
    p.add_argument("--stop-after", type=int, default=0, help="stop after this many differences (0: never)")
    p.add_argument("--limit", type=int, default=0, help="replay only the first N statements")
    p.add_argument("--strict-time", action="store_true", help="compare time and timestamp values too")
    p.add_argument("--strict-order", action="store_true",
                   help="count rows that differ only in order under ORDER BY as differences")
    p.add_argument("--lock-timeout-ms", type=int, default=5000)
    p.add_argument("--max-rows", type=int, default=10000, help="compare at most this many rows per result")
    args = p.parse_args(argv)

    ref = Target("ref", args.ref, args.db, args.lock_timeout_ms, args.max_rows)
    cand = Target("cand", args.cand, args.db, args.lock_timeout_ms, args.max_rows) if args.cand else None
    targets = [t for t in (ref, cand) if t]
    if not args.keep_db:
        for t in targets:
            t.recreate_db()

    counts: collections.Counter[str] = collections.Counter()
    skipped: collections.Counter[str] = collections.Counter()
    diffs: list[dict] = []
    ms = {t.name: 0.0 for t in targets}
    n = 0
    started = time.time()
    try:
        for ev in corpus.load(args.corpus):
            if args.limit and n >= args.limit:
                break
            n += 1
            if ev["kind"] != "stmt":
                skipped[ev["kind"]] += 1
                continue
            ra = ref.run(ev)
            ms["ref"] += ra.ms
            if cand:
                ca = cand.run(ev)
                ms["cand"] += ca.ms
                cat = compare(ev, ra, ca, args.strict_time)
                other = ca.brief()
            else:
                cat = None if ra.err == ev["err"] else "capture_error"
                other = {"err": ev["err"], "msg": ev["msg"]}
            if cat is None:
                counts["same"] += 1
                continue
            counts[cat] += 1
            if cat == "order_only" and not args.strict_order:
                continue
            if len(diffs) < args.max_diffs:
                diffs.append({
                    "i": ev["i"], "session": ev["s"], "category": cat,
                    "sql": ev["sql"][:4000], "ref": ra.brief(),
                    ("cand" if cand else "captured"): other,
                })
            if args.stop_after and sum(v for k, v in counts.items()
                                       if k not in ("same", "order_only")) >= args.stop_after:
                break
            if n % 20000 == 0:
                print(f"  {n} statements replayed", file=sys.stderr)
    finally:
        for t in targets:
            t.close()

    tolerated = set() if args.strict_order else {"order_only"}
    differing = sum(v for k, v in counts.items() if k != "same" and k not in tolerated)
    report = {
        "corpus": str(args.corpus),
        "statements": n,
        "compared": sum(counts.values()),
        "same": counts["same"],
        "differences": differing,
        "by_category": {k: v for k, v in counts.most_common() if k != "same" and k not in tolerated},
        "tolerated": {k: counts[k] for k in sorted(tolerated) if counts[k]},
        "skipped": dict(skipped),
        "server_ms": {k: round(v, 1) for k, v in ms.items()},
        "wall_s": round(time.time() - started, 1),
        "diffs": diffs,
    }
    if args.report:
        args.report.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    summary = {k: v for k, v in report.items() if k != "diffs"}
    print(json.dumps(summary, indent=2))
    return 1 if differing else 0


if __name__ == "__main__":
    sys.exit(main())
