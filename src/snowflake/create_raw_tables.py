import os
import re

import snowflake.connector
from cryptography.hazmat.primitives import serialization

key_path = os.path.expanduser("~/.secrets/snowflake_tf_key.p8")
with open(key_path, "rb") as f:
    key = serialization.load_pem_private_key(f.read(), password=None)
der = key.private_bytes(
    serialization.Encoding.DER,
    serialization.PrivateFormat.PKCS8,
    serialization.NoEncryption(),
)

# (lake folder, entity) -> a ds whose file has data, used only to read column types
SAMPLES = {
    ("postgres", "users"): "2026-10-27",
    ("postgres", "restaurants"): "2026-11-11",
    ("postgres", "orders"): "2026-10-15",
    ("postgres", "order_items"): "2026-10-15",
    ("postgres", "payments"): "2026-10-15",
    ("postgres", "couriers"): "2026-12-12",
    ("s3", "app_events"): "2026-10-01",
    ("s3", "driver_gps_pings"): "2026-10-01",
    ("sheets", "support_refunds_disputes"): "2026-12-11",
    ("sheets", "restuarant_commission_contracts"): "2026-12-11",  # typo kept: raw mirrors the source
    ("sheets", "marketing_campaigns_promos"): "2026-12-11",
    ("sheets", "courier_shifts_incentives"): "2026-12-11",
}


def widen(t: str) -> str:
    # Keep the scale, widen the precision (DL-015)
    return re.sub(r"NUMBER\(\d+,\s*(\d+)\)", r"NUMBER(38, \1)", t)


conn = snowflake.connector.connect(
    account="XRTTWXX-NF83026",
    user="TF_SERVICE",
    private_key=der,
    role="SYSADMIN",
    warehouse="CDEBITE_WH",
    database="CDEBITE",
    schema="RAW",
)

try:
    cur = conn.cursor()
    try:
        for (src, ent), ds in SAMPLES.items():
            cols = cur.execute(
                f"SELECT COLUMN_NAME, TYPE FROM TABLE(INFER_SCHEMA("
                f"LOCATION => '@LAKE_STAGE/{src}/{ent}/ds={ds}/', FILE_FORMAT => 'PARQUET_FF')) "
                f"ORDER BY ORDER_ID"
            ).fetchall()

            existing = {name.upper() for name, _ in cols}
            ddl_parts = [f"{name} {widen(typ)}" for name, typ in cols]

            ddl_parts.append("_SF_SOURCE_FILE VARCHAR")
            ddl_parts.append("_SF_LOADED_AT TIMESTAMP_LTZ")

            ddl_cols = ", ".join(ddl_parts)
            table = ent.upper()
            cur.execute(f"CREATE TABLE IF NOT EXISTS {table} ({ddl_cols})")
            cur.execute(f"ALTER TABLE {table} SET ENABLE_SCHEMA_EVOLUTION = TRUE")
            cur.execute(f"GRANT EVOLVE SCHEMA, DELETE ON TABLE {table} TO ROLE LOADER")
            print(f"{table}: {len(cols)} inferred columns ({len(ddl_parts)} total)")
 
        n = len(cur.execute("SHOW TABLES IN SCHEMA CDEBITE.RAW").fetchall())
        print("tables in RAW:", n, "(expect 12)")
    finally:
        cur.close()
finally:
    conn.close()