"""Run Odoo 20 against a throwaway PostgreSQL 16 and keep every statement it sent.

The run starts from an empty database created the way Odoo creates one,
installs the given modules (and runs their tests with --test-tags), then
turns the server's CSV log into a corpus (see corpus.py).

Output directory:
    corpus.jsonl.gz   the statements, in order
    manifest.json     Odoo commit, PostgreSQL version, command, test summary,
                      corpus statistics
    odoo.log          Odoo's own log
    postgresql.csv.gz the raw server log (with --keep-log)

Usage:
    python3 capture.py --out out/base -i base
    python3 capture.py --out out/base-tests -i base --test-tags /base
    python3 capture.py --out out/apps -i sale_management,account,stock,mail,website
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import corpus  # noqa: E402
import pgcluster  # noqa: E402

DB = "odoo_capture"
TEST_SUMMARY = re.compile(r"(\d+) failed, (\d+) error\(s\) of (\d+) tests")


def read_lock() -> dict[str, str]:
    out = {}
    for line in (HERE / "odoo.lock").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            out[k] = v
    return out


def odoo_cmd(python: str, odoo: Path, cluster: pgcluster.Cluster, data_dir: Path, args) -> list[str]:
    cmd = [
        python, str(odoo / "odoo-bin"),
        "--addons-path", str(odoo / "addons"),
        "--data-dir", str(data_dir),
        "-d", DB, "--db_host", str(cluster.sock), "--db_port", str(cluster.port),
        "--db_user", cluster.app_role, "--db-filter", f"^{DB}$",
        "--max-cron-threads", "0", "--http-port", str(args.http_port),
        "-i", args.init, "--stop-after-init", "--log-level", args.log_level,
    ]
    if args.with_demo:
        cmd.append("--with-demo")
    if args.unaccent:
        cmd.append("--unaccent")
    if args.test_tags:
        cmd += ["--test-enable", "--test-tags", args.test_tags]
    return cmd + list(args.odoo_args)


def main(argv: list[str] | None = None) -> int:
    lock = read_lock()
    work = Path(os.environ.get("WORK", HERE / ".work"))
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("-i", "--init", default="base", help="modules to install (Odoo's -i)")
    p.add_argument("--test-tags", help="run these tests (Odoo's --test-tags); turns on --test-enable")
    p.add_argument("--with-demo", action="store_true")
    p.add_argument("--unaccent", action="store_true")
    p.add_argument("--odoo", type=Path, default=work / "odoo")
    p.add_argument("--python", default=str(work / "venv" / "bin" / "python"))
    p.add_argument("--cluster-dir", type=Path, default=Path("/tmp/duckpg-odoo-capture"))
    p.add_argument("--port", type=int, default=5491)
    p.add_argument("--http-port", type=int, default=18069)
    p.add_argument("--log-level", default="info")
    p.add_argument("--keep-log", action="store_true", help="also keep the raw CSV log")
    p.add_argument("odoo_args", nargs="*", help="extra arguments for odoo-bin, after --")
    args = p.parse_args(argv)

    args.out.mkdir(parents=True, exist_ok=True)
    cluster = pgcluster.Cluster(args.cluster_dir, port=args.port)
    cluster.init(capture=True, fsync=False)
    cluster.start()
    t0 = time.time()
    try:
        pg_version = cluster.psql("postgres", "SHOW server_version")
        cluster.create_odoo_db(DB)
        cmd = odoo_cmd(args.python, args.odoo, cluster, args.cluster_dir / "filestore", args)
        print("$ " + " ".join(cmd), file=sys.stderr)
        with open(args.out / "odoo.log", "w") as log:
            rc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
    finally:
        cluster.wait_log_flushed()
        cluster.stop()
    elapsed = time.time() - t0

    events = corpus.build(cluster.csvlog, DB)
    corpus.write(events, args.out / "corpus.jsonl.gz")
    if args.keep_log:
        with open(cluster.csvlog, "rb") as src, gzip.open(args.out / "postgresql.csv.gz", "wb") as dst:
            shutil.copyfileobj(src, dst)

    odoo_log = (args.out / "odoo.log").read_text(errors="replace")
    tests = None
    for m in TEST_SUMMARY.finditer(odoo_log):
        tests = {"failed": int(m.group(1)), "errors": int(m.group(2)), "tests": int(m.group(3))}
    commit = subprocess.run(["git", "-C", str(args.odoo), "rev-parse", "HEAD"],
                            capture_output=True, text=True).stdout.strip()
    manifest = {
        "odoo_commit": commit,
        "odoo_commit_expected": lock.get("ODOO_COMMIT"),
        "postgresql": pg_version,
        "database": DB,
        "create_database": "ENCODING 'unicode' LC_COLLATE 'C' TEMPLATE template0",
        "init": args.init,
        "test_tags": args.test_tags,
        "with_demo": args.with_demo,
        "odoo_exit_code": rc,
        "elapsed_s": round(elapsed, 1),
        "tests": tests,
        "corpus": corpus.stats(iter(events)),
    }
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps({k: v for k, v in manifest.items() if k != "corpus"}, indent=2))
    print(f"{len(events)} statements in {args.out / 'corpus.jsonl.gz'}")
    if commit and lock.get("ODOO_COMMIT") and commit != lock["ODOO_COMMIT"]:
        print(f"warning: Odoo is at {commit}, odoo.lock says {lock['ODOO_COMMIT']}", file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())
