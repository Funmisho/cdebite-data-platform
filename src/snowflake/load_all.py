import argparse
import re
import sys
import time
from collections import defaultdict
from datetime import date, timedelta

from load_partition import connect, load_partition

PATH_RE = re.compile(r"/(sheets|s3|postgres)/([^/]+)/ds=(\d{4}-\d{2}-\d{2})/data\.parquet$")
MAX_CONSECUTIVE_FAILURES = 5

# the keys must match your real table names (typo kept in the contracts one).
EXPECTED = {
    "USERS": 2000, "RESTAURANTS": 120, "ORDERS": 15500, "PAYMENTS": 17327,
    "ORDER_ITEMS": 38754, "COURIERS": 150,
    "SUPPORT_REFUNDS_DISPUTES": 662, "RESTUARANT_COMMISSION_CONTRACTS": 240,
    "MARKETING_CAMPAIGNS_PROMOS": 5, "COURIER_SHIFTS_INCENTIVES": 3472,
}


def discover(conn):
    """Every (source, entity, ds) that exists in the lake, from LIST."""
    cur = conn.cursor()
    rows = cur.execute("LIST @LAKE_STAGE/").fetchall()
    cur.close()
    parts = set()
    for r in rows:
        m = PATH_RE.search(r[0])
        if m:
            parts.add(m.groups())
    return sorted(parts)


def find_gaps(parts):
    """Missing days between each (source, entity)'s first and last ds."""
    by = defaultdict(list)
    for s, e, d in parts:
        by[(s, e)].append(date.fromisoformat(d))
    gaps = {}
    for key, days in by.items():
        days.sort()
        have = set(days)
        span = (days[-1] - days[0]).days + 1
        missing = [days[0] + timedelta(n) for n in range(span)
                   if days[0] + timedelta(n) not in have]
        if missing:
            gaps[key] = [d.isoformat() for d in missing]
    return gaps


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source")
    ap.add_argument("--entity")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--from", dest="ds_from")   # YYYY-MM-DD, inclusive
    ap.add_argument("--to", dest="ds_to")       # YYYY-MM-DD, inclusive
    args = ap.parse_args()

    conn = connect()
    try:
        parts = discover(conn)
        todo = [p for p in parts
            if (not args.source or p[0] == args.source)
            and (not args.entity or p[1] == args.entity)
            and (not args.ds_from or p[2] >= args.ds_from)
            and (not args.ds_to or p[2] <= args.ds_to)]

        counts = defaultdict(int)
        for s, e, _ in todo:
            counts[(s, e)] += 1
        print(f"Found {len(parts)} partitions in the lake; {len(todo)} selected:")
        for (s, e), n in sorted(counts.items()):
            print(f"  {s}/{e}: {n}")

        gaps = find_gaps(todo)
        for (s, e), missing in gaps.items():
            print(f"WARNING gap in {s}/{e}: {len(missing)} missing days, e.g. {missing[:5]}")

        if args.dry_run:
            return 0

        loaded = defaultdict(int)
        failures, consecutive = [], 0
        for i, (s, e, d) in enumerate(todo, 1):
            t0 = time.time()
            try:
                n = load_partition(conn, s, e, d)
                loaded[e.upper()] += n
                consecutive = 0
                print(f"[{i}/{len(todo)}] OK   {s}/{e}/ds={d} rows={n} ({time.time()-t0:.1f}s)")
            except Exception as ex:     # noqa: BLE001 - collected, script exits non-zero
                consecutive += 1
                failures.append((s, e, d, str(ex)[:300]))
                print(f"[{i}/{len(todo)}] FAIL {s}/{e}/ds={d}: {str(ex)[:300]}")
                if consecutive >= MAX_CONSECUTIVE_FAILURES:
                    print(f"Stopping: {consecutive} failures in a row (systemic problem?)")
                    break

        # Reconciliation: table counts vs expected source totals
        print("\nTable counts:")
        problems = bool(failures)
        cur = conn.cursor()
        for table in sorted({e.upper() for _, e, _ in todo}):
            n = cur.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            exp = EXPECTED.get(table)
            note = "no expected value" if exp is None else ("OK" if n == exp else f"MISMATCH expected {exp}")
            if exp is not None and n != exp:
                problems = True
            if n != loaded[table]:
                note += f" | table {n} != loaded this run {loaded[table]}"
                full_run = not (args.source or args.entity or args.ds_from or args.ds_to)
                if full_run:
                    problems = True
            print(f"  {table}: {n} ({note})")
        cur.close()

        if failures:
            print(f"\n{len(failures)} failed partitions:")
            for f in failures:
                print("  ", f)
        return 1 if problems else 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())