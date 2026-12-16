import os, sys
import snowflake.connector
from cryptography.hazmat.primitives import serialization

src, ent, ds = sys.argv[1:4]
table = ent.upper()
path = f"{src}/{ent}/ds={ds}/data.parquet"   # same string METADATA$FILENAME will give

key = serialization.load_pem_private_key(
    open(os.path.expanduser("~/.secrets/snowflake_tf_key.p8"), "rb").read(), password=None)
der = key.private_bytes(serialization.Encoding.DER,
    serialization.PrivateFormat.PKCS8, serialization.NoEncryption())

conn = snowflake.connector.connect(
    account="XRTTWXX-NF83026", user="TF_SERVICE", private_key=der, role="SYSADMIN",
    warehouse="CDEBITE_WH", database="CDEBITE", schema="RAW", autocommit=False)
cur = conn.cursor()
try:
    cur.execute("USE ROLE LOADER")       # SYSADMIN inherits LOADER, so this tests LOADER's real privileges

    # verify the file actually exists on the stage before delete
    stage_files = cur.execute(f"LIST @LAKE_STAGE/{path}").fetchall()
    valid_files = [f for f in stage_files if f[0].endswith(".parquet") and f[1] > 0]
    if not valid_files:
        raise RuntimeError(f"Aborting load for {table}: no non-empty parquet file found at @LAKE_STAGE/{path}")

    # Idempotent replace inside an explicit transaction
    cur.execute(f"DELETE FROM {table} WHERE _SF_SOURCE_FILE = %s", (path,))
    print("deleted old rows:", cur.rowcount)

    cur.execute(
        f"COPY INTO {table} FROM @LAKE_STAGE/{path} "
        f"FILE_FORMAT = (FORMAT_NAME = PARQUET_FF) "
        f"MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
        f"INCLUDE_METADATA = (_SF_SOURCE_FILE = METADATA$FILENAME, "
        f"_SF_LOADED_AT = METADATA$START_SCAN_TIME) FORCE = TRUE")
    res = cur.fetchall()                      # read the COPY result once
    print("copy result:", res)

    # Normal per-file row: (file, status, rows_parsed, rows_loaded, error_limit, errors_seen, ...)
    # A "0 files processed" message would be a shorter row
    if not res or any(len(r) < 6 for r in res):
        raise RuntimeError(f"COPY returned no per-file result (nothing processed?): {res}")
    if any(r[1] != "LOADED" or r[5] != 0 for r in res):
        raise RuntimeError(f"COPY did not load cleanly: {res}")

    rows_loaded = sum(r[3] for r in res)
    n = cur.execute(
        f"SELECT COUNT(*) FROM {table} WHERE _SF_SOURCE_FILE = %s", (path,)
    ).fetchone()[0]
    if n != rows_loaded:
        raise RuntimeError(f"rows in table {n} != rows loaded {rows_loaded}")
    
    conn.commit()
except Exception:
    conn.rollback()
    raise
finally:
    conn.close()