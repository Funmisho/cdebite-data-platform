import datetime as dt
import os
import sys

import boto3
from azure.storage.blob import ContainerClient
from dotenv import load_dotenv

load_dotenv(".env")
BUCKET = "cde-capstone-project"
ENTITIES = ["app_events", "driver_gps_pings"]

s3 = boto3.Session(profile_name="cde", region_name="eu-central-1").client("s3")
lake = ContainerClient(
    f"https://{os.environ['ADLS_ACCOUNT']}.blob.core.windows.net",
    os.environ["ADLS_CONTAINER"], credential=os.environ["ADLS_SAS_WRITER"])

def copy_day(entity, d):
    prefix = f"cdebite/{entity}/year={d.year}/month={d.month:02d}/day={d.day:02d}/"
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])
    if len(objs) != 1:
        # DL-009 assumes one file per partition; anything else needs a human
        raise RuntimeError(f"{entity} {d}: expected 1 object, found {len(objs)}")
    obj = objs[0]
    body = s3.get_object(Bucket=BUCKET, Key=obj["Key"])["Body"].read()  # bytes untouched
    path = f"s3/{entity}/ds={d.isoformat()}/data.parquet"
    lake.upload_blob(
        path, body, overwrite=True,
        metadata={"source_key": obj["Key"].replace("=", "_"),  # metadata values must be simple ASCII
                  "source_etag": obj["ETag"].strip('"'),
                  "loaded_at": dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")})
    size = lake.get_blob_client(path).get_blob_properties().size
    assert size == obj["Size"], f"size mismatch {size} != {obj['Size']}"
    print(f"{entity} ds={d}: {size} bytes -> {path}")

if len(sys.argv) < 2:
    raise SystemExit("Usage: python3 src/extractors/s3_to_raw.py <YYYY-MM-DD> [YYYY-MM-DD]")

start = dt.date.fromisoformat(sys.argv[1])
end = dt.date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else start

failures = []
d = start
while d <= end:
    for e in ENTITIES:
        try:
            copy_day(e, d)
        except Exception as err:    # noqa: BLE001 - collected, script exits non-zero
            failures.append((e, d.isoformat(), str(err)))
    d += dt.timedelta(days=1)

if failures:
    print(f"\nFailed ({len(failures)}):", file=sys.stderr)
    for entity, day, err in failures:
        print(f"  - ({entity}, {day}, {err})", file=sys.stderr)
    sys.exit(1)