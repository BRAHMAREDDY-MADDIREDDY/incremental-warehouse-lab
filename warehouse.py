"""A small SQLite bronze/silver/gold warehouse for versioned synthetic orders."""

import argparse
from datetime import date
import json
from pathlib import Path
import sqlite3
import sys

FIELDS = ("event_id", "order_id", "version", "order_date", "status", "amount_cents")
BASE = Path(__file__).resolve().parent
SCHEMA = (BASE / "schema.sql").read_text(encoding="utf-8")


class DataError(ValueError):
    """Invalid or inconsistent upstream event."""


def parse_event(raw, location):
    """Validate the event contract and normalize it to a fixed tuple."""
    def fail(message):
        raise DataError(f"{location}: {message}")

    if not isinstance(raw, dict) or set(raw) != set(FIELDS):
        fail("expected exactly " + ", ".join(FIELDS))
    for field in ("event_id", "order_id"):
        value = raw[field]
        if not isinstance(value, str) or not value.strip() or value != value.strip():
            fail(f"{field} must be a nonblank string without outer whitespace")
    if type(raw["version"]) is not int or not 1 <= raw["version"] <= 1_000_000_000:
        fail("version must be an integer in [1, 1000000000]")
    try:
        if not isinstance(raw["order_date"], str):
            raise ValueError
        day = date.fromisoformat(raw["order_date"])
        if day.isoformat() != raw["order_date"]:
            raise ValueError
    except ValueError:
        fail("order_date must be a real canonical YYYY-MM-DD date")
    if raw["status"] not in ("pending", "paid", "cancelled"):
        fail("status must be pending, paid or cancelled")
    if type(raw["amount_cents"]) is not int or not 0 <= raw["amount_cents"] <= 1_000_000_000:
        fail("amount_cents must be an integer in [0, 1000000000]")
    return tuple(raw[name] for name in FIELDS)


def reject_duplicate_fields(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON field {key!r}")
        result[key] = value
    return result


def events(path):
    with open(path, encoding="utf-8") as file:
        for line_no, line in enumerate(file, 1):
            if not line.strip():
                continue
            location = f"{path}:{line_no}"
            try:
                raw = json.loads(line, object_pairs_hook=reject_duplicate_fields)
            except ValueError as exc:
                raise DataError(f"{location}: {exc}") from exc
            yield parse_event(raw, location)


def connect(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def ingest(db, path):
    """Commit a complete batch or roll back all bronze/silver/gold changes."""
    counters = dict(new_events=0, replayed_events=0, updated_orders=0, rebuilt_dates=0)
    changed_orders = set()
    affected_days = set()
    with db:
        db.execute("BEGIN IMMEDIATE")
        for event in events(path):
            event_id, order_id, version, *business = event
            existing = db.execute(
                "SELECT event_id, order_id, version, order_date, status, amount_cents "
                "FROM bronze_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            if existing is not None:
                if tuple(existing) != event:
                    raise DataError(f"event_id collision: {event_id}")
                counters["replayed_events"] += 1
                continue
            # Same order/version may arrive under a new ID, but must be
            # semantically identical; ambiguity is rejected even for stale data.
            same_version = db.execute(
                "SELECT order_date, status, amount_cents FROM bronze_events "
                "WHERE order_id = ? AND version = ? LIMIT 1", (order_id, version)
            ).fetchone()
            if same_version is not None and tuple(same_version) != tuple(business):
                raise DataError(f"conflicting order version: {order_id} v{version}")
            db.execute("INSERT INTO bronze_events VALUES (?, ?, ?, ?, ?, ?)", event)
            counters["new_events"] += 1
            changed_orders.add(order_id)

        for order_id in sorted(changed_orders):
            latest = db.execute(
                "SELECT order_id, version, order_date, status, amount_cents "
                "FROM bronze_events WHERE order_id = ? ORDER BY version DESC LIMIT 1", (order_id,)
            ).fetchone()
            previous = db.execute(
                "SELECT order_id, version, order_date, status, amount_cents "
                "FROM silver_orders WHERE order_id = ?", (order_id,)
            ).fetchone()
            if previous is not None and tuple(previous) == tuple(latest):
                continue
            if previous is not None:
                affected_days.add(previous["order_date"])
            affected_days.add(latest["order_date"])
            db.execute(
                """INSERT INTO silver_orders VALUES (?, ?, ?, ?, ?)
                   ON CONFLICT(order_id) DO UPDATE SET
                    version=excluded.version, order_date=excluded.order_date,
                    status=excluded.status, amount_cents=excluded.amount_cents""",
                tuple(latest)
            )
            counters["updated_orders"] += 1

        # A correction can shift an order between business dates; refresh BOTH.
        # The delete handles a previously populated date becoming empty.
        for day in sorted(affected_days):
            db.execute("DELETE FROM gold_daily WHERE order_date = ?", (day,))
            db.execute(
                """INSERT INTO gold_daily
                   SELECT order_date, COUNT(*),
                          SUM(CASE WHEN status = 'paid' THEN 1 ELSE 0 END),
                          SUM(CASE WHEN status = 'paid' THEN amount_cents ELSE 0 END)
                   FROM silver_orders WHERE order_date = ? GROUP BY order_date""",
                (day,)
            )
        counters["rebuilt_dates"] = len(affected_days)
    return counters


def report(db):
    return {
        "bronze_events": db.execute("SELECT COUNT(*) FROM bronze_events").fetchone()[0],
        "silver_orders": db.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0],
        "gold_daily": [dict(row) for row in db.execute(
            "SELECT * FROM gold_daily ORDER BY order_date"
        )],
    }


def audit(db):
    """Independently compare materialized layers against a full recomputation."""
    conflicts = db.execute(
        """SELECT COUNT(*) FROM (
            SELECT order_id, version FROM bronze_events GROUP BY order_id, version
            HAVING COUNT(DISTINCT order_date || '|' || status || '|' || amount_cents) > 1
        )"""
    ).fetchone()[0]
    expected_silver = [tuple(row) for row in db.execute(
        """WITH ranked AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY order_id ORDER BY version DESC, event_id
            ) AS rn FROM bronze_events
        )
        SELECT order_id, version, order_date, status, amount_cents
        FROM ranked WHERE rn = 1 ORDER BY order_id"""
    )]
    actual_silver = [tuple(row) for row in db.execute(
        "SELECT * FROM silver_orders ORDER BY order_id"
    )]
    # Use Python accumulation to independently verify the SQL aggregate.
    totals = {}
    for _, _, day, status, amount in expected_silver:
        current = totals.setdefault(day, [0, 0, 0])
        current[0] += 1
        if status == "paid":
            current[1] += 1
            current[2] += amount
    expected_gold = [(day, *values) for day, values in sorted(totals.items())]
    actual_gold = [tuple(row) for row in db.execute(
        "SELECT * FROM gold_daily ORDER BY order_date"
    )]
    checks = {
        "bronze_versions_consistent": conflicts == 0,
        "silver_matches_latest_versions": actual_silver == expected_silver,
        "gold_matches_recomputed_metrics": actual_gold == expected_gold,
    }
    return {"ok": all(checks.values()), "checks": checks}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, help="SQLite database path")
    sub = parser.add_subparsers(dest="command", required=True)
    load = sub.add_parser("ingest", help="load a JSONL batch transactionally")
    load.add_argument("path", type=Path)
    sub.add_parser("report", help="show current row counts and daily metrics")
    sub.add_parser("audit", help="verify materialized layers against source")
    args = parser.parse_args()
    db = None
    try:
        db = connect(args.db)
        if args.command == "ingest":
            result = {"ingest": ingest(db, args.path), **report(db)}
        elif args.command == "audit":
            result = audit(db)
        else:
            result = report(db)
        print(json.dumps(result, indent=2))
        return 0 if result.get("ok", True) else 1
    except (DataError, UnicodeError, OSError, sqlite3.Error) as exc:
        print(f"warehouse: {exc}", file=sys.stderr)
        return 2
    finally:
        if db is not None:
            db.close()


if __name__ == "__main__":
    sys.exit(main())
