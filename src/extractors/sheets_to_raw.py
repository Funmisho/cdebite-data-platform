import datetime as dt
import io
import os
import sys

import pandas as pd
from azure.storage.blob import ContainerClient
from dotenv import load_dotenv
from google.oauth2 import service_account
from googleapiclient.discovery import build

load_dotenv()
KEY = os.path.expanduser(os.environ.get("GOOGLE_SHEETS_KEY_PATH", "~/.secrets/cdebite-sheets-reader.json"))
SHEETS = {
    "support_refunds_disputes": "1qOAAlUoMxD8oJghAtBecSWnoCiDBreaD_QdP2yVbeQU",
    "restuarant_commission_contracts": "15CmYnXKZhpogT1KkQhrlhehShIDxnBhpNmGj6hXeUTM",
    "marketing_campaigns_promos": "16eyCYP6HZAQ26ozzJebnn13LJ4c_7KrypFTWTfr7bAM",
    "courier_shifts_incentives": "1UZrHEDg__B9NUKpdubOuxwyyBPq8DJZpLsNWK3i-tmU",
}
now = dt.datetime.now(dt.UTC)
ds = dt.date.fromisoformat(sys.argv[1]).isoformat() if len(sys.argv) > 1 else now.strftime("%Y-%m-%d")

creds = service_account.Credentials.from_service_account_file(
    KEY, scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
svc = build("sheets", "v4", credentials=creds)
lake = ContainerClient(
    f"https://{os.environ['ADLS_ACCOUNT']}.blob.core.windows.net",
    os.environ["ADLS_CONTAINER"], credential=os.environ["ADLS_SAS_WRITER"])

for name, sid in SHEETS.items():
    v = svc.spreadsheets().values().get(
        spreadsheetId=sid, range="Sheet1",
        valueRenderOption="UNFORMATTED_VALUE",
        dateTimeRenderOption="SERIAL_NUMBER").execute()["values"]
    hdr, rows = v[0], v[1:]
    df = pd.DataFrame([r + [None] * (len(hdr) - len(r)) for r in rows], columns=hdr)
    df["_source_sheet_id"] = sid
    df["_ds"] = ds
    df["_loaded_at"] = now.isoformat()
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    path = f"sheets/{name}/ds={ds}/data.parquet"
    lake.upload_blob(path, buf.getvalue(), overwrite=True)
    print(f"{name}: {len(df)} rows -> {path}")