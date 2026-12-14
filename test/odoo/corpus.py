"""Turn a PostgreSQL 16 CSV log into a replayable SQL corpus, and describe it.

A corpus is a gzip'd JSON-lines file. Each line is one statement as a client
sent it, in the order the server logged it:

    {"i": 0, "s": "6758...", "n": 3, "db": "odoo", "app": "odoo-123",
     "kind": "stmt", "sql": "SELECT ...", "err": null, "msg": null}

kind is "stmt" for a simple-protocol statement (what psycopg2 and so Odoo
send), "copy_in" for COPY ... FROM STDIN (the rows are not in the log, so a
replay can't reproduce it), and "extended" for an extended-protocol execute
(parameters are only in the log's detail line, so it is not replayed).
err is the SQLSTATE the statement failed with, msg its message.

Usage:
    python3 corpus.py build LOG.csv OUT.jsonl.gz [--db NAME]
    python3 corpus.py stats CORPUS.jsonl.gz
"""

from __future__ import annotations

import argparse
import collections
import csv
import gzip
import json
import re
import sys
from pathlib import Path
from typing import Iterator

# PostgreSQL 16 csvlog columns, in order.
CSV_COLUMNS = [
    "log_time", "user_name", "database_name", "process_id", "connection_from",
    "session_id", "session_line_num", "command_tag", "session_start_time",
    "virtual_transaction_id", "transaction_id", "error_severity", "sql_state_code",
    "message", "detail", "hint", "internal_query", "internal_query_pos", "context",
    "query", "query_pos", "location", "application_name", "backend_type",
    "leader_pid", "query_id",
]

COPY_IN = re.compile(r"^\s*COPY\b.*\bFROM\s+STDIN\b", re.IGNORECASE | re.DOTALL)

csv.field_size_limit(sys.maxsize)


def read_csvlog(path: Path) -> Iterator[dict[str, str]]:
    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        for row in csv.reader(f):
            if len(row) < len(CSV_COLUMNS):
                row = row + [""] * (len(CSV_COLUMNS) - len(row))
            yield dict(zip(CSV_COLUMNS, row))


def build(log: Path, db: str | None) -> list[dict]:
    """Return corpus events from a CSV log, keeping only client backends."""
    events: list[dict] = []
    last_by_session: dict[str, dict] = {}
    for row in read_csvlog(log):
        if row["backend_type"] and row["backend_type"] != "client backend":
            continue
        if db and row["database_name"] != db:
            continue
        sev = row["error_severity"]
        msg = row["message"]
        sid = row["session_id"]
        if sev == "LOG" and msg.startswith("statement: "):
            sql = msg[len("statement: "):]
            ev = {
                "i": len(events), "s": sid, "n": int(row["session_line_num"] or 0),
                "db": row["database_name"], "app": row["application_name"],
                "kind": "copy_in" if COPY_IN.match(sql) else "stmt",
                "sql": sql, "err": None, "msg": None,
            }
            events.append(ev)
            last_by_session[sid] = ev
        elif sev == "LOG" and msg.startswith("execute "):
            sql = msg.split(": ", 1)[1] if ": " in msg else msg
            ev = {
                "i": len(events), "s": sid, "n": int(row["session_line_num"] or 0),
                "db": row["database_name"], "app": row["application_name"],
                "kind": "extended", "sql": sql, "err": None, "msg": None,
            }
            events.append(ev)
            last_by_session[sid] = ev
        elif sev == "ERROR":
            ev = last_by_session.get(sid)
            if ev is not None and ev["err"] is None and (not row["query"] or row["query"] == ev["sql"]):
                ev["err"] = row["sql_state_code"]
                ev["msg"] = msg
    return events


def write(events: list[dict], out: Path) -> None:
    with gzip.open(out, "wt", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev, ensure_ascii=False) + "\n")


def load(path: Path) -> Iterator[dict]:
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


# Features the plan tracks (docs: odoo-server-plan.md section 2). Each is a
# case-insensitive regex over the statement text.
FEATURES = {
    "savepoint": r"^\s*(SAVEPOINT|ROLLBACK\s+TO|RELEASE)\b",
    "for_update": r"\bFOR\s+(NO\s+KEY\s+)?UPDATE\b",
    "for_share": r"\bFOR\s+(KEY\s+)?SHARE\b",
    "skip_locked": r"\bSKIP\s+LOCKED\b",
    "nowait": r"\bNOWAIT\b",
    "advisory_lock": r"\bpg_(try_)?advisory",
    "lock_table": r"^\s*LOCK\s+(TABLE\s+)?",
    "listen_notify": r"^\s*(LISTEN|UNLISTEN|NOTIFY)\b|\bpg_notify\s*\(",
    "sequence": r"\b(nextval|setval|currval)\s*\(|\b(CREATE|ALTER|DROP)\s+SEQUENCE\b|\bpg_sequences\b",
    "catalog": r"\b(pg_catalog\.|pg_class|pg_attribute|pg_constraint|pg_index|pg_indexes|pg_namespace|pg_type|pg_proc|pg_depend|pg_description|information_schema\.)",
    "regclass": r"::regclass\b",
    "jsonb": r"\bjsonb\b|->>|->|\?\||@>",
    "on_conflict": r"\bON\s+CONFLICT\b",
    "returning": r"\bRETURNING\b",
    "update_from_values": r"\bUPDATE\b.*\bFROM\s*\(\s*VALUES\b",
    "unaccent": r"\bunaccent\s*\(",
    "trigram": r"\b(similarity|word_similarity)\s*\(|\bpg_trgm\b|\bgin_trgm_ops\b",
    "ilike": r"\bILIKE\b",
    "array": r"\barray_agg\s*\(|\bunnest\s*\(|=\s*ANY\s*\(|\bARRAY\[",
    "recursive_cte": r"\bWITH\s+RECURSIVE\b",
    "window": r"\bOVER\s*\(",
    "distinct_on": r"\bDISTINCT\s+ON\b",
    "at_time_zone": r"\bAT\s+TIME\s+ZONE\b",
    "to_char": r"\bto_char\s*\(",
    "temp_table": r"\bCREATE\s+(LOCAL\s+)?TEMP(ORARY)?\s+TABLE\b",
    "copy": r"^\s*COPY\b",
    "ddl": r"^\s*(CREATE|ALTER|DROP|COMMENT\s+ON|TRUNCATE)\b",
    "exclude_constraint": r"\bEXCLUDE\s+USING\b",
    "partial_index": r"\bCREATE\s+(UNIQUE\s+)?INDEX\b.*\bWHERE\b",
    "set_local": r"^\s*SET\s+LOCAL\b",
}
FEATURE_RE = {k: re.compile(v, re.IGNORECASE | re.DOTALL) for k, v in FEATURES.items()}
FIRST_WORD = re.compile(r"^\s*(?:/\*.*?\*/\s*)*([A-Za-z]+)", re.DOTALL)


def stats(events: Iterator[dict]) -> dict:
    total = 0
    sessions: set[str] = set()
    kinds: collections.Counter[str] = collections.Counter()
    verbs: collections.Counter[str] = collections.Counter()
    errors: collections.Counter[str] = collections.Counter()
    features: collections.Counter[str] = collections.Counter()
    for ev in events:
        total += 1
        sessions.add(ev["s"])
        kinds[ev["kind"]] += 1
        m = FIRST_WORD.match(ev["sql"])
        verbs[(m.group(1).upper() if m else "?")] += 1
        if ev["err"]:
            errors[ev["err"]] += 1
        for name, rx in FEATURE_RE.items():
            if rx.search(ev["sql"]):
                features[name] += 1
    return {
        "statements": total,
        "sessions": len(sessions),
        "kinds": dict(kinds.most_common()),
        "verbs": dict(verbs.most_common()),
        "errors": dict(errors.most_common()),
        "features": dict(sorted(features.items(), key=lambda kv: -kv[1])),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build", help="build a corpus from a PostgreSQL 16 CSV log")
    b.add_argument("log", type=Path)
    b.add_argument("out", type=Path)
    b.add_argument("--db", help="keep only statements sent to this database")
    s = sub.add_parser("stats", help="summarize a corpus")
    s.add_argument("corpus", type=Path)
    args = p.parse_args(argv)
    if args.cmd == "build":
        events = build(args.log, args.db)
        write(events, args.out)
        print(f"{len(events)} statements -> {args.out}")
    else:
        print(json.dumps(stats(load(args.corpus)), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
