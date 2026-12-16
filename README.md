# CDEBite Unified Data Platform

A data platform for **CDEBite**, a Lisbon-based on-demand food delivery company. It unifies transactional, event and spreadsheet data into a modelled Snowflake warehouse, orchestrated with Airflow, provisioned with Terraform and packaged with Docker.

**Author:** Akinmi Oluwabukunmi Ebenezer ([@Funmisho](https://github.com/Funmisho))

## Status

| Component | Status |
|---|---|
| Terraform: remote state, Azure data lake, Snowflake objects and grants | Done |
| Extractors (S3, Postgres, Google Sheets) | Done, reconciled to source |
| Snowflake stage, raw tables and idempotent loader | Done, all 12 entities loaded and reconciled |
| dbt staging, marts, tests | In progress |
| Airflow DAGs (retries, alerts) | TODO |
| Docker image and Docker Hub push | TODO |
| CI/CD (GitHub Actions) | TODO |

## 1. Business problem

CDEBite's data lives in three disconnected places: a Supabase Postgres database, Parquet event and GPS files in AWS S3, and four manually maintained Google Sheets. That leaves four blind spots:

| Problem | What this platform provides |
|---|---|
| Unclear order profitability | Contribution margin per order using the commission in force at order time, discounts, refunds and courier cost |
| Unexplained delays and cancellations | Order timings joined with courier GPS and shift data |
| Unverified promo and funnel performance | Promo usage reconciled against orders; event data modelled for funnel analysis |
| Data reliability | Cleaning, de-duplication, reconciliation tests, replayable loads |

## 2. Architecture

```mermaid
flowchart LR
  subgraph Sources
    PG[("Supabase Postgres")]
    S3[("AWS S3 Parquet")]
    GS["Google Sheets"]
  end
  subgraph Airflow["Airflow (Docker)"]
    EX["Python extractors"]
    LOAD["COPY INTO"]
    DBT["dbt run + test"]
  end
  PG --> EX
  S3 --> EX
  GS --> EX
  EX --> RAW[("ADLS Gen2 raw Parquet")]
  RAW --> LOAD --> SFRAW[("Snowflake RAW")]
  SFRAW --> DBT --> STG["STAGING"] --> MARTS["MARTS"]
  TF["Terraform"] -.-> RAW
  TF -.-> SFRAW
```

Extract each source into an unmodified Parquet raw layer in Azure, load it into Snowflake with `COPY INTO`, then clean and model it with dbt. Airflow orchestrates, Terraform provisions, CI/CD ships the Docker image. Airflow and Docker are still planned.

## 3. Tools and why

| Tool | Why |
|---|---|
| Python | Full control over incremental extraction and the raw file layout |
| ADLS Gen2 | Cheap, Parquet-friendly raw layer with real folders |
| Snowflake | Flexible, simple to operate at this scale |
| SAS stage + `COPY INTO` | A storage integration needs admin consent this account lacks; native tables query faster than external ones |
| dbt | SQL transformations with built-in tests |
| Airflow | Retries, scheduling, backfills, alerting |
| Terraform | Reproducible infrastructure, remote state in Azure Blob |
| Docker, GitHub Actions | One reproducible image; lint on push, build and push on merge |

## 4. Project structure

```
cdebite-data-platform/
├── infra/
│   ├── bootstrap/bootstrap.sh   # one-time Terraform state storage
│   └── terraform/               # lake, Snowflake database, roles, grants
├── src/
│   ├── extractors/              # s3_to_raw.py, postgres_to_raw.py, sheets_to_raw.py
│   └── snowflake/               # create_stage.py, create_raw_tables.py,
│                                # load_partition.py, load_all.py
├── dbt/                         # in progress
├── airflow/dags/                # planned
├── Dockerfile, docker-compose.yml   # planned
└── .github/workflows/           # planned
```

## 5. Setup

**Prerequisites:** Azure CLI, Terraform >= 1.9, Python 3.x, Docker, an AWS profile `cde` with read access to the source bucket and SSM, a Snowflake trial account, and a Google Cloud service account with the four sheets shared as Viewer.

1. Clone, create a virtual environment, install dependencies, copy `.env.example` to `.env`.
2. Run `infra/bootstrap/bootstrap.sh` once to create the Terraform state storage.
3. `cd infra/terraform && terraform init && terraform plan -out=tfplan && terraform apply tfplan`
4. Generate two container-level SAS tokens on `raw` (a writer and a read-only reader for Snowflake) and put them in `.env`.
5. Create a key-pair Snowflake service user for Terraform, export its private key as `SNOWFLAKE_PRIVATE_KEY`, and apply the Snowflake resources.
6. Create the stage and tables:
   ```bash
   python src/snowflake/create_stage.py
   python src/snowflake/create_raw_tables.py
   ```
7. Extract, then load:
   ```bash
   python src/extractors/s3_to_raw.py 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py orders 2026-10-01 2026-11-01
   python src/extractors/sheets_to_raw.py
   cd src/snowflake && python load_all.py --dry-run && python load_all.py
   ```
   `load_all.py` finds every partition in the lake, loads each in its own transaction, and reconciles table counts against the source totals.
8. TODO: `docker compose up` and triggering the DAGs.

> **Security:** `.env`, `*.tfvars`, `*.tfstate*`, `tfplan`, key files and tokens are git-ignored. SAS tokens expire and must be rotated; the reader token also lives in the Snowflake stage, so update both.

## 6. How it works

**Raw layer:** an unmodified copy of each source plus load metadata, stored at `raw/<source>/<entity>/ds=YYYY-MM-DD/data.parquet`. Paths are deterministic, so rerunning a date overwrites the same file.

| Source | `ds` means | Strategy |
|---|---|---|
| S3 events and GPS | Event day | Copy files byte-for-byte |
| Postgres users, restaurants, orders, payments | Day of `updated_at` | Extract by `updated_at`, re-extracting a lookback window |
| Postgres order_items | Parent order's day | Loaded via the parent order |
| Postgres couriers, Google Sheets | Snapshot date | Full snapshot |

**Late data:** each run re-extracts the last few daily partitions so late-arriving rows are caught without overlaps.

**Loading:** per partition, in one transaction, the loader deletes that file's rows, runs `COPY INTO`, checks the result (status, errors, row count) and commits only if everything is clean. Reruns never duplicate rows and a failed load rolls back. New source columns are added automatically; removed, renamed or retyped columns fail loudly. All raw timestamps are UTC (checked against Postgres).

**Access control:** `LOADER` writes RAW, `TRANSFORMER` reads RAW and builds STAGING and MARTS, `REPORTER` reads MARTS.

**Replay:** the data covers October 2026, so the pipeline is demonstrated by replaying 1-31 October. Idempotency is shown by running a date twice and comparing counts.

**Retries and alerts:** TODO.

## 7. Data model and tests

Layers: `RAW` (loaded as-is), `STAGING` (typed, cleaned, de-duplicated), `MARTS` (business-ready).

**Margin per order (v0.1):**
```
platform revenue = commission_pct x subtotal + delivery_fee - discount_amount
margin           = platform revenue - approved refunds - allocated courier cost
```
The platform funds discounts, commission applies to the pre-discount subtotal, and gateway fees are excluded. Delivered orders count, cancelled orders are excluded, in-flight orders stay pending, and every order stays in the fact table with a `margin_status` so totals reconcile. Each order joins to the commission contract in force on its order date (rates change on 17 Oct 2026). Courier cost allocation and refund treatment are still open.

**Tests:** reconciliation (item sums equal order subtotals; total = subtotal + delivery fee - discount), plus unique, not-null, accepted-value, relationship and freshness tests.

## 8. CI/CD

TODO: lint on every push; on merge to `main`, build the image and push it to Docker Hub, with credentials in GitHub Actions secrets.

## 9. Findings (preliminary, re-verify against final models)

- **Promotions don't behave as configured.** All five codes give about 10.3-10.5% off (about EUR 6.15), while the sheet defines 15% or a fixed EUR 5.
- **Payment friction.** 1,454 delivered orders (12%) needed a payment retry, and 1,098 orders (7%) were cancelled after only failed payments. All of those had `preparing_at` set, which suggests preparation starts before payment succeeds. TODO: confirm this is real behaviour and not a data artefact.
- **Funnel drop-off can't be measured.** All 15,500 app sessions end in an order, so the event data contains only converting sessions. Capturing abandoned sessions would fix this.
- **Stuck orders.** 2,000 orders sit in intermediate states. TODO: check whether they are spread across the month.
- **Data quality.** 832 GPS pings were duplicated by retries and are removed in staging. Ten early funnel events are missing for five sessions that began just before the data window.
- **Credentials.** Database credentials are a plain `String` in SSM and should be a `SecureString`.

## 10. Limitations

- One month of static data; incremental behaviour is shown by replay.
- Gateway fees are not in the data; "peak" for courier bonuses is undefined.
- Shift timestamps carry no time zone; Portuguese local time is assumed (clocks change 25 Oct 2026).
- The Snowflake trial and SAS tokens expire; no storage integration is possible on this account.