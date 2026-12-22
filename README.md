# CDEBite Unified Data Platform

A data platform for **CDEBite**, a Lisbon-based on-demand food delivery company. It brings transactional, event and spreadsheet data into a modelled Snowflake warehouse, orchestrated with Airflow, provisioned with Terraform, packaged with Docker and shipped through GitHub Actions.

## Status

| Component | Status |
|---|---|
| Terraform: remote state, Azure data lake, Snowflake database, roles, grants, service users | Done |
| Extractors (S3, Postgres, Google Sheets) | Done, reconciled to source |
| Snowflake stage, raw tables, idempotent loader | Done, 742 partitions loaded and reconciled |
| dbt staging, margin mart, tests | Done, 13 models and 41 tests pass |
| Airflow DAG with retries and failure alerts | Done, runs end to end; rerun idempotency verified |
| Docker image on Docker Hub | Done, `funmisho/cdebite-pipeline` |
| CI/CD (GitHub Actions) | Done |

## 1. Business problem

CDEBite's data lives in three disconnected places: a Supabase Postgres database, Parquet event and GPS files in AWS S3, and four manually maintained Google Sheets.

| Problem | What this release delivers | What is still to do |
|---|---|---|
| Unclear order profitability | Margin per order: commission in force at order time, discounts, refunds and courier cost | Confirm the courier cost unit |
| Unexplained delays and cancellations | Order, GPS and shift data loaded and cleaned in one warehouse | Model that joins them |
| Unverified promo and funnel performance | Promo discounts checked against orders; event data cleaned | Session-level funnel model; capture of abandoned sessions |
| Data reliability | De-duplication, reconciliation tests, replayable loads, alerts | Monitoring beyond email |

## 2. Architecture

```mermaid
flowchart LR
  subgraph Sources
    PG[("Supabase Postgres")]
    S3[("AWS S3 Parquet")]
    GS["Google Sheets"]
  end
  subgraph Airflow["Airflow (Docker Compose)"]
    PRE["SAS expiry check"] --> EX["Python extractors"] --> LOAD["COPY INTO"] --> DBT["dbt build"]
  end
  PG --> EX
  S3 --> EX
  GS --> EX
  EX --> RAW[("ADLS Gen2 raw Parquet")]
  RAW --> LOAD --> SFRAW[("Snowflake RAW")]
  SFRAW --> DBT --> STG["STAGING"] --> MARTS["MARTS"]
  Airflow -.->|failure email| MAIL["Mailpit inbox"]
  TF["Terraform"] -.-> RAW
  TF -.-> SFRAW
```

Each source is extracted into a Parquet raw layer in Azure, loaded into Snowflake with `COPY INTO`, then cleaned and modelled with dbt.

## 3. Tools and why

| Tool | Why |
|---|---|
| Python | Full control over incremental extraction and the raw file layout |
| ADLS Gen2 | Low-cost raw layer with real folders, well suited to Parquet |
| Snowflake | Flexible and simple to operate at this scale |
| SAS stage + `COPY INTO` | A storage integration needs admin consent this account lacks; native tables query faster than external ones |
| dbt-core + dbt-snowflake | SQL transformations with built-in tests |
| Airflow 3.0.6 (LocalExecutor) | Retries, scheduling and alerting without a Celery cluster |
| Mailpit | Local SMTP inbox for alert emails, with no accounts or passwords |
| Terraform | Reproducible infrastructure, with remote state in Azure Blob |
| Docker, GitHub Actions | One reproducible image, linted, built and pushed automatically |

## 4. Project structure

```
cdebite-data-platform/
├── .github/workflows/             # ci.yml (lint), cd.yml (build and push)
├── infra/
│   ├── bootstrap/bootstrap.sh     # one-time Terraform state storage
│   └── terraform/                 # lake, Snowflake database, roles, grants, service users
├── src/
│   ├── extractors/                # s3_to_raw.py, postgres_to_raw.py, sheets_to_raw.py
│   └── snowflake/                 # create_stage.py, create_raw_tables.py,
│                                  # load_partition.py, load_all.py
├── dbt/
│   ├── models/staging/            # 12 staging models, sources, tests
│   ├── models/marts/              # fct_order_margin
│   ├── macros/                    # generate_schema_name
│   └── tests/                     # reconciliation tests
├── airflow/dags/                  # cdebite_daily.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt               # extractors and loader
├── requirements-dbt.txt           # dbt, installed in a separate environment
├── DECISION_LOG.md                # design decisions and their status
└── .env.example
```

## 5. Setup

**Prerequisites:** Azure CLI, Terraform >= 1.9, Python 3.12, Docker with Compose, an AWS profile `cde` with read access to the source bucket and SSM, a Snowflake account, and a Google Cloud service account with the four sheets shared as Viewer.

1. Clone, create a virtual environment, `pip install -r requirements.txt`, and copy `.env.example` to `.env`.
2. Run `infra/bootstrap/bootstrap.sh` once to create the Terraform state storage.
3. Generate key pairs for the Snowflake users (Terraform, dbt, loader) with `openssl` into `~/.secrets`. Only public keys go into `infra/terraform/terraform.tfvars`.
4. Export the Terraform user's private key as `SNOWFLAKE_PRIVATE_KEY`, then:
   ```bash
   cd infra/terraform && terraform init && terraform plan -out=tfplan && terraform apply tfplan
   ```
5. Generate two SAS tokens on the `raw` container (a writer, and a read-only reader for Snowflake) and put them in `.env`.
6. Create the stage and tables:
   ```bash
   python src/snowflake/create_stage.py
   python src/snowflake/create_raw_tables.py
   ```
7. Run the first backfill (the DAG only maintains October 2026):
   ```bash
   python src/extractors/s3_to_raw.py 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py users 2026-04-04 2026-11-01
   python src/extractors/postgres_to_raw.py restaurants 2025-11-05 2026-11-01
   python src/extractors/postgres_to_raw.py orders 2026-10-01 2026-11-01
   python src/extractors/postgres_to_raw.py order_items 2026-10-01 2026-11-01
   python src/extractors/postgres_to_raw.py payments 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py couriers 2026-12-12
   python src/extractors/sheets_to_raw.py 2026-12-11
   cd src/snowflake && python load_all.py --dry-run && python load_all.py
   ```
8. Build the models in a separate environment holding `requirements-dbt.txt`:
   ```bash
   export DBT_PRIVATE_KEY_PATH=~/.secrets/dbt_svc_key.p8
   cd dbt && dbt build --profiles-dir .
   ```
9. Run Airflow:
   - In `.env`, set `AIRFLOW_UID` (output of `id -u`), `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_JWT_SECRET` and any other blank names listed in `.env.example`. Generate secrets with `openssl rand -hex 32`.
   - Copy only the `cde` profile from `~/.aws` into `~/.secrets/aws_credentials_cde` and `aws_config_cde`, so no other profile is mounted.
   - Start the stack and run one date:
   ```bash
   docker compose build
   docker compose up airflow-init
   docker compose up -d
   docker compose exec airflow-scheduler airflow dags unpause cdebite_daily
   docker compose exec airflow-scheduler airflow dags trigger cdebite_daily --logical-date 2026-10-15T00:00:00+00:00
   ```
   Airflow UI: http://localhost:8080. Alert inbox: http://localhost:8025.

> **Security:** `.env`, `*.tfvars`, Terraform state and plans, and key files are git-ignored and kept out of the image by `.dockerignore`. Keys are mounted read-only at runtime. SAS tokens expire and must be rotated; the reader token also lives in the Snowflake stage, so update both. Airflow's metadata database uses a local password and is not exposed outside Compose.

## 6. How it works

**Raw layer:** source data plus load metadata, stored at `raw/<source>/<entity>/ds=YYYY-MM-DD/data.parquet`. Paths are deterministic, so rerunning a date overwrites the same file.

| Source | `ds` means | Strategy |
|---|---|---|
| S3 events and GPS | Event day | Copy files byte for byte |
| Postgres users, restaurants, orders, payments | Day of `updated_at` | Extract by `updated_at` with a lookback |
| Postgres order_items | Parent order's day | Extract through the parent order |
| Postgres couriers, Google Sheets | Snapshot date | Full snapshot |

**Orchestration:** the `cdebite_daily` DAG runs:

1. **Preflight:** fails if a SAS token has expired and logs a warning when under 7 days remain.
2. **Extract:** S3, Sheets and one task per Postgres table, at most three tasks at once.
3. **Load:** the date window, then the snapshot partitions.
4. **dbt build:** all models and tests.

**Late data:** each run covers `ds` and the two days before it (never earlier than 1 October), so late rows are picked up without overlapping partitions.

**Retries and alerts:** tasks retry twice, one minute apart (the preflight does not retry). A task that finally fails sends an email to Mailpit. This was verified with a real task failure. The alert address is set in the DAG; a real mail server would also need login and TLS added there.

**Replays:** the data covers October 2026, so the DAG is demonstrated by running past logical dates. Sheets and couriers take a snapshot-date parameter that defaults to the existing partitions, so a replay rewrites the same files. In production this would be the logical date.

**Loading:** the loader runs as a least-privilege Snowflake user (`LOADER_SVC`). Per partition, in one transaction, it checks that the file exists, deletes that file's rows, runs `COPY INTO`, checks the result and commits only if it is clean. It stops after five failures in a row. A full load reconciles table counts with both the source totals and the rows loaded; a date-window load checks the source totals only. New source columns are added automatically; removed, renamed or retyped columns fail loudly.

**Idempotency evidence:** running the DAG repeatedly for 15 October left every table count unchanged, and the margin mart kept the same content fingerprint (`hash_agg = -8531740258514597477`).

**Access control:** `LOADER_SVC` writes RAW, `DBT_SVC` reads RAW and builds STAGING and MARTS, and the `REPORTER` role reads MARTS. Terraform uses a separate admin user that never enters the container.

## 7. Data model and tests

**Layers:** `RAW` (loaded as is), `STAGING` (typed, cleaned, de-duplicated views, one per raw table), `MARTS` (business-ready tables).

**Staging rules:** keep the newest version of each key; for retried GPS pings keep the earliest arrival; keep the latest Sheets snapshot; convert Google serial dates; standardise promo codes and statuses; strip the `#` prefix from refund order ids and lowercase them so they join to orders.

**Margin per order (`fct_order_margin`, one row per order):**

```
platform revenue = commission_rate x subtotal + delivery_fee - discount_amount
margin           = platform revenue - approved refunds - allocated courier cost
```

- The platform is assumed to fund discounts; commission applies to the pre-discount subtotal; gateway fees are excluded.
- Each order joins to the commission contract in force at `placed_at`.
- Delivered orders are calculated, cancelled orders excluded and in-flight orders left pending, each marked by `margin_status` (12,402 / 1,098 / 2,000).
- Pending refunds are shown in a separate column and not deducted.
- Shifts cannot be matched to orders by time, so each courier's total shift cost (hours x base rate) is spread evenly over their delivered orders. Peak bonuses are excluded.

**Tests:** unique and not-null keys, accepted values, relationships, and reconciliation tests: staging row counts equal raw, order total equals subtotal plus fee minus discount, the mart has one row per order, allocated courier cost equals total shift cost, and every delivered order has exactly one successful payment.

## 8. CI/CD

| Workflow | Runs on | Does |
|---|---|---|
| `ci.yml` | Every push and pull request | Lints `src` and `airflow/dags` with a pinned version of ruff |
| `cd.yml` | Push to `main` | Lints, builds the image and pushes it to Docker Hub tagged `latest` and with the commit SHA |

Docker Hub credentials are stored as GitHub Actions secrets.

## 9. Findings and recommendations

| Finding | Recommendation |
|---|---|
| All five promo codes give about 10.3 to 10.5% off (about EUR 6.15), while the sheet defines 15%, 20%, 10%, 25% or a fixed EUR 5 | Check the promo engine against the campaign sheet |
| Courier cost (291,888) exceeds platform revenue (207,157); net margin after refunds is about -98,300 on delivered orders. This is an estimate (see Limitations) | Record which shift served each order and confirm the rate unit before acting |
| 2,000 orders (about 13%) are paid but still placed, preparing or picked up, spread across all 31 days | Investigate why orders are not closing; alert on stuck orders |
| 1,454 delivered orders (about 12%) needed a payment retry | Review payment failure reasons |
| All 1,098 cancelled orders had no successful payment but had a preparation timestamp | Confirm whether kitchens start before payment succeeds |
| All 15,500 app sessions end in an order, so drop-off cannot be measured | Capture abandoned sessions |
| 832 GPS pings were duplicated by retries | Keep de-duplication; ask the source to send retries idempotently |
| Database credentials are a plain `String` in AWS SSM | Store them as `SecureString` |

## 10. Limitations

- One month of static data; incremental behaviour is shown by replay.
- The DAG covers 1 to 31 October. Postgres partitions dated 1 November are loaded by the backfill only.
- Courier cost uses a whole-period allocation, and the hourly rate is assumed to be EUR per hour.
- Expected source totals in the loader are fixed for this dataset; live data would need totals queried from the source.
- Shift timestamps carry no time zone, and contract dates are compared with UTC order times, so a few orders around the 16/17 October contract change may get the other rate (about 20).
- Names, emails and phone numbers are carried into staging but kept out of the marts.
- The Snowflake trial and SAS tokens expire.
- Follow-ups: rotate the storage account key, and remove unused keys and the Terraform Snowflake user or its key.