import os

import snowflake.connector
from cryptography.hazmat.primitives import serialization
from dotenv import load_dotenv

load_dotenv(".env")
key_path = os.path.expanduser("~/.secrets/snowflake_tf_key.p8")
with open(key_path, "rb") as f:
    key = serialization.load_pem_private_key(f.read(), password=None)
der = key.private_bytes(serialization.Encoding.DER,
    serialization.PrivateFormat.PKCS8, serialization.NoEncryption())

conn = snowflake.connector.connect(
    account="XRTTWXX-NF83026", user="TF_SERVICE", private_key=der,
    role="SYSADMIN", warehouse="CDEBITE_WH", database="CDEBITE", schema="RAW")
cur = conn.cursor()

acct, cont = os.environ["ADLS_ACCOUNT"], os.environ["ADLS_CONTAINER"]
sas = os.environ["ADLS_SAS_READER"]          # reader token only (rl), never the writer

cur.execute("CREATE FILE FORMAT IF NOT EXISTS PARQUET_FF TYPE = PARQUET")
cur.execute(
    f"CREATE OR REPLACE STAGE LAKE_STAGE "
    f"URL = 'azure://{acct}.blob.core.windows.net/{cont}/' "
    f"CREDENTIALS = (AZURE_SAS_TOKEN = '?{sas}') "
    f"FILE_FORMAT = PARQUET_FF")
cur.execute("GRANT USAGE ON STAGE LAKE_STAGE TO ROLE LOADER")
cur.execute("GRANT USAGE ON FILE FORMAT PARQUET_FF TO ROLE LOADER")

rows = cur.execute("LIST @LAKE_STAGE/postgres/orders/ds=2026-10-15/").fetchall()
print("files visible through the stage:", len(rows))
conn.close()