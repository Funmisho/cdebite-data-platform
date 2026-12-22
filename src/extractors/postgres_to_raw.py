import datetime as dt
import io
import json
import os
import sys
import uuid

import boto3
import pandas as pd
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from azure.storage.blob import ContainerClient
from dotenv import load_dotenv

load_dotenv(".env")
SCHEMA = "cde_capstone_project"
SSM_PARAM = "/production/supabase/database/credentials"

# Whitelist: table name -> incremental SQL (window on the PARENT's updated_at for order_items).
S = SCHEMA
INCREMENTAL = {
    t: f"SELECT * FROM {S}.{t} WHERE updated_at >= %s AND updated_at < %s ORDER BY 1"
    for t in ("users", "restaurants", "orders", "payments")
}
INCREMENTAL["order_items"] = (
    f"SELECT oi.* FROM {S}.order_items oi JOIN {S}.orders o ON o.order_id = oi.order_id "
    "WHERE o.updated_at >= %s AND o.updated_at < %s ORDER BY 1"
)
SNAPSHOT = {"couriers"}  # no updated_at: full copy per run date (DL-005)

def connect():
    raw = boto3.Session(profile_name="cde").client("ssm").get_parameter(
        Name=SSM_PARAM, WithDecryption=True)["Parameter"]["Value"]
    c = json.loads(raw)
    return psycopg.connect(
        host=c["host"], port=5432, dbname=c["database_name"],
        user=c["username"], password=c["password"], sslmode="require",
        options="-c default_transaction_read_only=on")

lake = ContainerClient(
    f"https://{os.environ['ADLS_ACCOUNT']}.blob.core.windows.net",
    os.environ["ADLS_CONTAINER"], credential=os.environ["ADLS_SAS_WRITER"])

def to_df(cur, rows, ds, extracted_at):
    df = pd.DataFrame(rows, columns=[c.name for c in cur.description])
    for c in df.columns:  # parquet can't store uuid objects directly
        if df[c].map(lambda x: isinstance(x, uuid.UUID)).any():
            df[c] = df[c].map(lambda x: None if x is None else str(x))
    df["_ds"] = ds.isoformat()
    df["_extracted_at"] = extracted_at
    return df

def write(table, d, tbl):
    buf = io.BytesIO()
    pq.write_table(tbl, buf)
    lake.upload_blob(f"postgres/{table}/ds={d.isoformat()}/data.parquet",
                     buf.getvalue(), overwrite=True)

def main(table, start, end):
    if table not in INCREMENTAL and table not in SNAPSHOT:
        raise SystemExit(f"{table} not supported; choose from {sorted(set(INCREMENTAL) | SNAPSHOT)}")
    extracted_at = dt.datetime.now(dt.UTC).isoformat()
    failures = []
    with connect() as conn, conn.cursor() as cur:
        # one-row sample fixes the schema, so empty days get the same column types
        cur.execute(f"SELECT * FROM {S}.{table} LIMIT 1")
        schema = pa.Table.from_pandas(
            to_df(cur, cur.fetchall(), start, extracted_at), preserve_index=False).schema

        if table in SNAPSHOT:
            cur.execute(f"SELECT * FROM {S}.{table} ORDER BY 1")
            rows = cur.fetchall()
            write(table, start, pa.Table.from_pandas(
                to_df(cur, rows, start, extracted_at), preserve_index=False))
            print(f"{table} ds={start}: {len(rows)} rows")
            return

        d = start
        while d <= end:
            try:
                lo = dt.datetime(d.year, d.month, d.day, tzinfo=dt.UTC)
                hi = lo + dt.timedelta(days=1)  # half-open: a row lands in exactly one day
                cur.execute(INCREMENTAL[table], (lo, hi))
                rows = cur.fetchall()
                tbl = (pa.Table.from_pandas(to_df(cur, rows, d, extracted_at), preserve_index=False)
                       if rows else schema.empty_table())  # write empty days so stale files get replaced
                write(table, d, tbl)
                print(f"{table} ds={d}: {len(rows)} rows")
            except Exception as err:    # noqa: BLE001 - collected, script exits non-zero
                conn.rollback()
                failures.append((table, d.isoformat(), str(err)[:120]))
            d += dt.timedelta(days=1)

    if failures:
        print(f"\nFailed ({len(failures)}):", file=sys.stderr)
        for t, day, err in failures:
            print(f"  {t} | {day} | {err}", file=sys.stderr)
        sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit("Usage: postgres_to_raw.py <table> [start YYYY-MM-DD] [end YYYY-MM-DD]\n"
                         "       couriers takes at most one date (default: today UTC)")
    t = sys.argv[1]
    today = dt.datetime.now(dt.UTC).date()
    s = dt.date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else today
    e = dt.date.fromisoformat(sys.argv[3]) if len(sys.argv) > 3 else s
    main(t, s, e)