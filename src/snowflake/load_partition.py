import os, sys
import snowflake.connector
from cryptography.hazmat.primitives import serialization

ACCOUNT = "XRTTWXX-NF83026"


def connect():
    """One connection, role LOADER, autocommit off. Switch to LOADER_SVC later."""
    key = serialization.load_pem_private_key(
        open(os.path.expanduser("~/.secrets/snowflake_tf_key.p8"), "rb").read(), password=None)
    der = key.private_bytes(serialization.Encoding.DER,
        serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    conn = snowflake.connector.connect(
        account=ACCOUNT, user="TF_SERVICE", private_key=der, role="SYSADMIN",
        warehouse="CDEBITE_WH", database="CDEBITE", schema="RAW", autocommit=False)
    cur = conn.cursor()
    cur.execute("USE ROLE LOADER")
    cur.close()
    return conn


def load_partition(conn, src, ent, ds):
    """Replace one partition. Returns rows loaded. Rolls back and raises on any problem."""
    table = ent.upper()
    path = f"{src}/{ent}/ds={ds}/data.parquet"   # same string METADATA$FILENAME gives
    cur = conn.cursor()
    try:
        stage_files = cur.execute(f"LIST @LAKE_STAGE/{path}").fetchall()
        valid = [f for f in stage_files if f[0].endswith(".parquet") and f[1] > 0]
        if not valid:
            raise RuntimeError(f"no non-empty parquet file at @LAKE_STAGE/{path}")

        cur.execute(f"DELETE FROM {table} WHERE _SF_SOURCE_FILE = %s", (path,))

        cur.execute(
            f"COPY INTO {table} FROM @LAKE_STAGE/{path} "
            f"FILE_FORMAT = (FORMAT_NAME = PARQUET_FF) "
            f"MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE "
            f"INCLUDE_METADATA = (_SF_SOURCE_FILE = METADATA$FILENAME, "
            f"_SF_LOADED_AT = METADATA$START_SCAN_TIME) FORCE = TRUE")
        res = cur.fetchall()                       # read the COPY result once

        if not res or any(len(r) < 6 for r in res):
            raise RuntimeError(f"COPY returned no per-file result: {res}")
        if any(r[1] != "LOADED" or r[5] != 0 for r in res):
            raise RuntimeError(f"COPY did not load cleanly: {res}")

        rows_loaded = sum(r[3] for r in res)
        n = cur.execute(
            f"SELECT COUNT(*) FROM {table} WHERE _SF_SOURCE_FILE = %s", (path,)
        ).fetchone()[0]
        if n != rows_loaded:
            raise RuntimeError(f"rows in table {n} != rows loaded {rows_loaded}")

        conn.commit()
        return rows_loaded
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()


if __name__ == "__main__":
    src, ent, ds = sys.argv[1:4]
    conn = connect()
    try:
        print(f"{src}/{ent}/ds={ds}: loaded {load_partition(conn, src, ent, ds)} rows")
    finally:
        conn.close()