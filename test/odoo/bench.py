"""Baseline benchmarks for Odoo 20 on a PostgreSQL-compatible server.

Runs the same measurements against stock PostgreSQL 16 now, and against the
DuckDB-backed server later, so the two can be compared with --compare.

Measurements (each can be skipped):
  install    wall time of `odoo-bin -i <modules>` on an empty database
  sql        latency of a primary-key lookup, of a one-row UPDATE + COMMIT,
             and of an Odoo-shaped transaction (20 UPDATEs + 1 INSERT)
  http       an Odoo server with --workers, driven over HTTP by 1, 4 and 16
             simulated users: log in, list 80 partners, create and confirm a
             sale order, invoice it and post the invoice
  analytics  a pivot of account.move.line by account and month, through the
             ORM and as plain SQL, after copying lines up to --lines rows

By default a throwaway PostgreSQL 16 cluster is started; give --db-host and
--db-port to measure another server instead.

Usage:
    python3 bench.py --out out/bench-pg16.json
    python3 bench.py --out out/bench-pg16.json --lines 1000000
    python3 bench.py --compare out/bench-pg16.json out/bench-duck.json
"""

from __future__ import annotations

import argparse
import http.cookiejar
import json
import os
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pgcluster  # noqa: E402

DB = "odoo_bench"
MODULES = "sale_management,account"


# -- small helpers -----------------------------------------------------------

def pct(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    k = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return s[k]


def summary(ms: list[float]) -> dict:
    return {
        "n": len(ms),
        "p50_ms": round(pct(ms, 0.50), 3),
        "p95_ms": round(pct(ms, 0.95), 3),
        "p99_ms": round(pct(ms, 0.99), 3),
        "mean_ms": round(statistics.fmean(ms), 3) if ms else None,
    }


def timed(fn) -> float:
    t0 = time.perf_counter()
    fn()
    return (time.perf_counter() - t0) * 1000


# -- server under test -------------------------------------------------------

class Server:
    """Where Odoo's database lives: a throwaway cluster or a given host/port."""

    def __init__(self, args):
        self.cluster = None
        if args.db_host:
            self.host, self.port, self.user = args.db_host, args.db_port, args.db_user
        else:
            self.cluster = pgcluster.Cluster(args.cluster_dir, port=args.port)
            if not (args.reuse_cluster and (self.cluster.data / "PG_VERSION").exists()):
                self.cluster.init(capture=False, fsync=not args.no_fsync)
            self.cluster.start()
            self.host, self.port, self.user = str(self.cluster.sock), args.port, self.cluster.app_role

    def dsn(self, db: str) -> str:
        user = f" user={self.user}" if self.user else ""
        return f"host={self.host} port={self.port}{user} dbname={db}"

    def connect(self, db: str):
        import psycopg2
        return psycopg2.connect(self.dsn(db))

    def recreate_db(self) -> None:
        conn = self.connect("postgres")
        conn.autocommit = True
        with conn.cursor() as cr:
            cr.execute(f'DROP DATABASE IF EXISTS "{DB}" WITH (FORCE)')
            cr.execute(f'CREATE DATABASE "{DB}" ENCODING \'unicode\' LC_COLLATE \'C\' TEMPLATE template0')
        conn.close()

    def version(self) -> str:
        conn = self.connect("postgres")
        with conn.cursor() as cr:
            cr.execute("SELECT version()")
            v = cr.fetchone()[0]
        conn.close()
        return v

    def stop(self) -> None:
        if self.cluster:
            self.cluster.stop()

    def odoo_db_args(self) -> list[str]:
        out = ["--db_host", str(self.host), "--db_port", str(self.port)]
        if self.user:
            out += ["--db_user", self.user]
        return out


def odoo_base_cmd(args, server: Server) -> list[str]:
    return [
        args.python, str(args.odoo / "odoo-bin"),
        "--addons-path", str(args.odoo / "addons"),
        "--data-dir", str(args.cluster_dir.parent / "duckpg-odoo-bench-filestore"),
        "-d", DB, "--db-filter", f"^{DB}$",
        *server.odoo_db_args(),
    ]


# -- install -----------------------------------------------------------------

def bench_install(args, server: Server, log) -> dict:
    server.recreate_db()
    cmd = odoo_base_cmd(args, server) + ["-i", args.modules, "--stop-after-init",
                                         "--max-cron-threads", "0", "--log-level", "warn"]
    t0 = time.time()
    rc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
    if rc != 0:
        raise SystemExit(f"odoo-bin -i {args.modules} failed with exit code {rc}; see the log")
    return {"modules": args.modules, "seconds": round(time.time() - t0, 1)}


# -- sql ---------------------------------------------------------------------

def bench_sql(args, server: Server) -> dict:
    conn = server.connect(DB)
    conn.autocommit = False
    cr = conn.cursor()
    cr.execute("""
        CREATE TABLE IF NOT EXISTS duckpg_bench_kv (
            id serial PRIMARY KEY, k integer NOT NULL, v numeric, note varchar,
            write_date timestamp without time zone)
    """)
    cr.execute("TRUNCATE duckpg_bench_kv RESTART IDENTITY")
    cr.execute("""
        INSERT INTO duckpg_bench_kv (k, v, note, write_date)
        SELECT g, g * 1.5, 'row ' || g, now() at time zone 'UTC' FROM generate_series(1, %s) g
    """, (args.kv_rows,))
    conn.commit()
    cr.execute("ANALYZE duckpg_bench_kv")
    conn.commit()
    rnd = random.Random(42)
    n = args.sql_iterations
    out = {"rows": args.kv_rows}

    # Odoo's cursors run every transaction in REPEATABLE READ.
    conn.set_session(isolation_level="REPEATABLE READ")

    def lookup():
        cr.execute(f"SELECT id, k, v, note FROM duckpg_bench_kv WHERE id = {rnd.randint(1, args.kv_rows)}")
        cr.fetchall()
        conn.commit()
    out["pk_lookup"] = summary([timed(lookup) for _ in range(n)])

    def update_commit():
        cr.execute(
            f"UPDATE duckpg_bench_kv SET v = v + 1, write_date = (now() at time zone 'UTC') "
            f"WHERE id = {rnd.randint(1, args.kv_rows)}")
        conn.commit()
    out["update_commit"] = summary([timed(update_commit) for _ in range(n)])

    def odoo_txn():
        for _ in range(20):
            cr.execute(
                f"UPDATE duckpg_bench_kv SET v = v + 1, write_date = (now() at time zone 'UTC') "
                f"WHERE id = {rnd.randint(1, args.kv_rows)}")
        cr.execute("INSERT INTO duckpg_bench_kv (k, v, note, write_date) "
                   "VALUES (0, 1.25, 'new', now() at time zone 'UTC') RETURNING id")
        cr.fetchone()
        conn.commit()
    out["odoo_txn_20u_1i"] = summary([timed(odoo_txn) for _ in range(max(1, n // 10))])

    cr.execute("DROP TABLE duckpg_bench_kv")
    conn.commit()
    conn.close()
    return out


# -- http --------------------------------------------------------------------

class Client:
    """A browser-like JSON-RPC client: one session cookie, call_kw like the web client."""

    def __init__(self, base: str):
        self.base = base
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.seq = 0

    def rpc(self, path: str, params: dict):
        self.seq += 1
        body = json.dumps({"jsonrpc": "2.0", "method": "call", "id": self.seq, "params": params}).encode()
        req = urllib.request.Request(self.base + path, data=body, headers={"Content-Type": "application/json"})
        with self.opener.open(req, timeout=120) as r:
            resp = json.loads(r.read())
        if resp.get("error"):
            err = resp["error"]
            raise RuntimeError(f"{path}: {err.get('data', {}).get('message') or err.get('message')}")
        return resp.get("result")

    def login(self, login="admin", password="admin"):
        return self.rpc("/web/session/authenticate", {"db": DB, "login": login, "password": password})

    def call(self, model: str, method: str, args=(), kwargs=None):
        return self.rpc(f"/web/dataset/call_kw/{model}.{method}",
                        {"model": model, "method": method, "args": list(args), "kwargs": kwargs or {}})


def wait_http(base: str, seconds: int = 120) -> None:
    deadline = time.time() + seconds
    req = urllib.request.Request(base + "/web/webclient/version_info", data=b'{"jsonrpc": "2.0", "params": {}}',
                                 headers={"Content-Type": "application/json"})
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(req, timeout=5):
                return
        except urllib.error.HTTPError:
            return  # the server answered
        except OSError:
            time.sleep(1)
    raise SystemExit(f"Odoo did not answer on {base} within {seconds}s")


def prepare_data(c: Client) -> dict:
    """Make sure there is a chart of accounts, a customer and a few products."""
    company_id = c.call("res.users", "read", [[2]], {"fields": ["company_id"]})[0]["company_id"][0]
    journals = c.call("account.journal", "search", [[["type", "=", "sale"]]])
    if not journals:
        c.call("account.chart.template", "try_loading", [[], "generic_coa", company_id])
    partners = [c.call("res.partner", "create", [{"name": f"Bench customer {i}", "email": f"c{i}@example.com",
                                                   "city": "Hanoi"}]) for i in range(80)]
    products = [c.call("product.product", "create", [{"name": f"Bench product {i}", "list_price": 10 + i,
                                                       "type": "service", "invoice_policy": "order"}])
                for i in range(5)]
    return {"company_id": company_id, "partners": partners, "products": products}


def sale_flow(c: Client, data: dict, rnd: random.Random) -> None:
    lines = [[0, 0, {"product_id": rnd.choice(data["products"]), "product_uom_qty": rnd.randint(1, 5)}]
             for _ in range(3)]
    so = c.call("sale.order", "create", [{"partner_id": rnd.choice(data["partners"]), "order_line": lines}])
    c.call("sale.order", "action_confirm", [[so]])
    ctx = {"active_model": "sale.order", "active_ids": [so], "active_id": so}
    wiz = c.call("sale.advance.payment.inv", "create",
                 [{"advance_payment_method": "delivered", "sale_order_ids": [[6, 0, [so]]]}], {"context": ctx})
    c.call("sale.advance.payment.inv", "create_invoices", [[wiz]], {"context": ctx})
    inv = c.call("sale.order", "read", [[so]], {"fields": ["invoice_ids"]})[0]["invoice_ids"]
    c.call("account.move", "action_post", [inv])


PARTNER_SPEC = {"display_name": {}, "email": {}, "phone": {}, "city": {}, "country_id": {"fields": {"display_name": {}}}}


def bench_http(args, server: Server, log) -> dict:
    base = f"http://127.0.0.1:{args.http_port}"
    cmd = odoo_base_cmd(args, server) + ["--http-port", str(args.http_port), "--workers", str(args.workers),
                                         "--max-cron-threads", "1", "--log-level", "warn",
                                         "--limit-time-real", "600", "--limit-time-cpu", "600"]
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_http(base)
        setup = Client(base)
        setup.login()
        data = prepare_data(setup)
        sale_flow(setup, data, random.Random(1))  # warm up and check the flow works
        results = {"workers": args.workers}
        for users in args.users:
            results[f"users_{users}"] = run_users(base, data, users, args.http_seconds)
        return results
    finally:
        proc.terminate()
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            proc.kill()


def run_users(base: str, data: dict, users: int, seconds: float) -> dict:
    lat: dict[str, list[float]] = {"login": [], "list_partners": [], "sale_flow": []}
    errors: dict[str, int] = {k: 0 for k in lat}
    lock = threading.Lock()
    stop_at = time.time() + seconds

    def worker(n: int):
        rnd = random.Random(n)
        while time.time() < stop_at:
            c = Client(base)
            steps = [
                ("login", lambda: c.login()),
                ("list_partners", lambda: c.call("res.partner", "web_search_read", [], {
                    "domain": [], "specification": PARTNER_SPEC, "limit": 80})),
                ("sale_flow", lambda: sale_flow(c, data, rnd)),
            ]
            for name, fn in steps:
                try:
                    ms = timed(fn)
                    with lock:
                        lat[name].append(ms)
                except Exception as e:  # noqa: BLE001
                    with lock:
                        errors[name] += 1
                    print(f"  {name}: {e}", file=sys.stderr)
                    break

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(users)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall = time.time() - t0
    return {
        "seconds": round(wall, 1),
        "requests_per_s": round(sum(len(v) for v in lat.values()) / wall, 2),
        **{k: {**summary(v), "errors": errors[k]} for k, v in lat.items()},
    }


# -- analytics ---------------------------------------------------------------

PIVOT_SQL = """
    SELECT account_id, date_trunc('month', date) AS month, sum(balance), count(*)
    FROM account_move_line WHERE parent_state = 'posted'
    GROUP BY account_id, date_trunc('month', date)
"""


def inflate_lines(server: Server, target: int) -> int:
    """Copy posted move lines (with new ids and spread-out dates) until there are `target`."""
    conn = server.connect(DB)
    cr = conn.cursor()
    cr.execute("SELECT count(*) FROM account_move_line")
    have = cr.fetchone()[0]
    if have == 0 or have >= target:
        conn.close()
        return have
    cr.execute("""
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'account_move_line' AND column_name <> 'id'
        ORDER BY ordinal_position
    """)
    cols = [r[0] for r in cr.fetchall()]
    collist = ", ".join(f'"{c}"' for c in cols)
    while have < target:
        batch = min(have, target - have)
        # Same lines again, each moved back 0 to 729 days so the pivot has many months.
        sel = ", ".join(
            f"l.date - ((l.id::bigint * 7919 + {have}) %% 730)::int" if col == "date" else f'l."{col}"' for col in cols)
        cr.execute(f"""
            INSERT INTO account_move_line ({collist})
            SELECT {sel} FROM (SELECT * FROM account_move_line ORDER BY id LIMIT %s) l
        """, (batch,))
        conn.commit()
        have += batch
    cr.execute("ANALYZE account_move_line")
    conn.commit()
    conn.close()
    return have


def bench_analytics(args, server: Server, log) -> dict:
    rows = inflate_lines(server, args.lines)
    out = {"account_move_line_rows": rows}
    conn = server.connect(DB)
    cr = conn.cursor()

    def sql_pivot():
        cr.execute(PIVOT_SQL)
        cr.fetchall()
        conn.rollback()
    out["sql_pivot"] = summary([timed(sql_pivot) for _ in range(args.analytics_iterations)])
    conn.close()

    base = f"http://127.0.0.1:{args.http_port}"
    cmd = odoo_base_cmd(args, server) + ["--http-port", str(args.http_port), "--workers", "0",
                                         "--max-cron-threads", "0", "--log-level", "warn"]
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_http(base)
        c = Client(base)
        c.login()

        def orm_pivot():
            c.call("account.move.line", "formatted_read_group",
                   [[["parent_state", "=", "posted"]], ["account_id", "date:month"], ["balance:sum", "__count"]])
        out["orm_pivot"] = summary([timed(orm_pivot) for _ in range(args.analytics_iterations)])
    finally:
        proc.terminate()
        try:
            proc.wait(30)
        except subprocess.TimeoutExpired:
            proc.kill()
    return out


# -- compare -----------------------------------------------------------------

def flatten(d: dict, prefix: str = "") -> dict[str, float]:
    out = {}
    for k, v in d.items():
        key = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            out.update(flatten(v, key))
        elif isinstance(v, (int, float)) and (k.endswith("_ms") or k in ("seconds", "requests_per_s")):
            out[key] = float(v)
    return out


def compare(base_path: Path, cand_path: Path) -> int:
    base = flatten(json.loads(base_path.read_text())["results"])
    cand = flatten(json.loads(cand_path.read_text())["results"])
    print(f"{'metric':60} {'base':>12} {'cand':>12} {'cand/base':>10}")
    for k in sorted(base.keys() & cand.keys()):
        b, c = base[k], cand[k]
        ratio = (c / b) if b else float("nan")
        print(f"{k:60} {b:12.2f} {c:12.2f} {ratio:10.2f}")
    return 0


# -- main --------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    work = Path(os.environ.get("WORK", HERE / ".work"))
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, help="write results here (JSON)")
    p.add_argument("--compare", nargs=2, type=Path, metavar=("BASE", "CAND"), help="compare two result files")
    p.add_argument("--skip", default="", help="comma list of install,sql,http,analytics to skip")
    p.add_argument("--modules", default=MODULES)
    p.add_argument("--odoo", type=Path, default=work / "odoo")
    p.add_argument("--python", default=str(work / "venv" / "bin" / "python"))
    p.add_argument("--db-host")
    p.add_argument("--db-port", type=int, default=5432)
    p.add_argument("--db-user")
    p.add_argument("--cluster-dir", type=Path, default=Path("/tmp/duckpg-odoo-bench"))
    p.add_argument("--port", type=int, default=5492)
    p.add_argument("--reuse-cluster", action="store_true",
                   help="keep the cluster (and its database) from the last run, e.g. with --skip install")
    p.add_argument("--no-fsync", action="store_true", help="throwaway cluster without fsync (not for real numbers)")
    p.add_argument("--http-port", type=int, default=18070)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--users", type=lambda s: [int(x) for x in s.split(",")], default=[1, 4, 16])
    p.add_argument("--http-seconds", type=float, default=60)
    p.add_argument("--kv-rows", type=int, default=100_000)
    p.add_argument("--sql-iterations", type=int, default=2000)
    p.add_argument("--lines", type=int, default=0, help="copy account.move.line up to this many rows first")
    p.add_argument("--analytics-iterations", type=int, default=10)
    args = p.parse_args(argv)
    if args.compare:
        return compare(*args.compare)
    if not args.out:
        p.error("--out is required unless --compare is given")
    skip = set(filter(None, args.skip.split(",")))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    log_path = args.out.with_suffix(".odoo.log")

    server = Server(args)
    results: dict = {}
    try:
        doc = {
            "server": server.version(),
            "odoo_commit": subprocess.run(["git", "-C", str(args.odoo), "rev-parse", "HEAD"],
                                          capture_output=True, text=True).stdout.strip(),
            "settings": {k: (str(v) if isinstance(v, Path) else v) for k, v in vars(args).items()},
            "results": results,
        }
        steps = [("install", bench_install), ("sql", lambda a, s, _log: bench_sql(a, s)),
                 ("http", bench_http), ("analytics", bench_analytics)]
        with open(log_path, "w") as log:
            for name, fn in steps:
                if name in skip:
                    continue
                print(f"{name} ...", file=sys.stderr)
                results[name] = fn(args, server, log)
                # Save after each part, so a failure later keeps what was measured.
                args.out.write_text(json.dumps(doc, indent=2))
        args.out.write_text(json.dumps(doc, indent=2))
        print(json.dumps(results, indent=2))
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
