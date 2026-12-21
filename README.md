# CDEBite Unified Data Platform

A data platform for **CDEBite**, a Lisbon-based on-demand food delivery company. It unifies transactional, event and spreadsheet data into a modelled Snowflake warehouse, orchestrated with Airflow, provisioned with Terraform and packaged with Docker.

## Status

| Component | Status |
|---|---|
| Terraform: remote state, Azure data lake, Snowflake objects, roles, grants, service users | Done |
| Extractors (S3, Postgres, Google Sheets) | Done, reconciled to source |
| Snowflake stage, raw tables, idempotent loader | Done, 742 partitions loaded and reconciled |
| dbt staging, margin mart, tests | Done, 54 of 54 nodes pass |
| Docker image and Compose stack (Airflow 3.0.6, Mailpit) | Built and running locally |
| Airflow DAG (retries, failure alerts, idempotency demo) | In progress |
| Docker Hub push | TODO |
| CI/CD (GitHub Actions) | TODO |

## 1. Business problem

CDEBite's data lives in three disconnected places: a Supabase Postgres database, Parquet event and GPS files in AWS S3, and four manually maintained Google Sheets. That leaves four blind spots:

| Problem | What this platform provides |
|---|---|
| Unclear order profitability | Margin per order using the commission in force at order time, discounts, refunds and courier cost |
| Unexplained delays and cancellations | Order timings joined with courier GPS and shift data |
| Unverified promo and funnel performance | Promo usage reconciled against orders; event data modelled per session |
| Data reliability | Cleaning, de-duplication, reconciliation tests, replayable loads |

## 2. Architecture

```mermaid
flowchart LR
  subgraph Sources
    PG[("Supabase Postgres")]
    S3[("AWS S3 Parquet")]
    GS["Google Sheets"]
  end
  subgraph Airflow["Airflow (Docker Compose)"]
    EX["Python extractors"]
    LOAD["COPY INTO"]
    DBT["dbt build"]
  end
  PG --> EX
  S3 --> EX
  GS --> EX
  EX --> RAW[("ADLS Gen2 raw Parquet")]
  RAW --> LOAD --> SFRAW[("Snowflake RAW")]
  SFRAW --> DBT --> STG["STAGING"] --> MARTS["MARTS"]
  AF["Failure alerts (email)"] -.-> Airflow
  TF["Terraform"] -.-> RAW
  TF -.-> SFRAW
```

Each source is extracted into an unmodified Parquet raw layer in Azure, loaded into Snowflake with `COPY INTO`, then cleaned and modelled with dbt. Airflow orchestrates the steps, Terraform provisions the infrastructure, and the code ships as one Docker image.

## 3. Tools and why

| Tool | Why |
|---|---|
| Python | Full control over incremental extraction and the raw file layout |
| ADLS Gen2 | Cheap, Parquet-friendly raw layer with real folders |
| Snowflake | Flexible and simple to operate at this scale |
| SAS stage + `COPY INTO` | A storage integration needs admin consent this account lacks; native tables query faster than external ones |
| dbt-core + dbt-snowflake | SQL transformations with built-in tests |
| Airflow 3.0.6 (LocalExecutor) | Retries, scheduling, backfills, alerting, without a Celery cluster |
| Mailpit | Local SMTP inbox for alert emails, no accounts or secrets |
| Terraform | Reproducible infrastructure, remote state in Azure Blob |
| Docker, GitHub Actions | One reproducible image; lint on push, build and push on merge |

## 4. Project structure

```
cdebite-data-platform/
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
├── airflow/dags/                  # DAG (in progress)
├── Dockerfile
├── docker-compose.yml
├── requirements.txt               # extractors and loader
├── requirements-dbt.txt           # dbt-core, dbt-snowflake (separate environment)
└── .dockerignore
```

## 5. Setup

**Prerequisites:** Azure CLI, Terraform >= 1.9, Python 3.12, Docker with Compose, an AWS profile `cde` with read access to the source bucket and SSM, a Snowflake trial account, and a Google Cloud service account with the four sheets shared as Viewer.

1. Clone, create a virtual environment, `pip install -r requirements.txt`, copy `.env.example` to `.env`.
2. Run `infra/bootstrap/bootstrap.sh` once to create the Terraform state storage.
3. Generate key pairs for the Snowflake users (Terraform, dbt, loader) with `openssl` into `~/.secrets`. Only the public keys go into `infra/terraform/terraform.tfvars`.
4. Export the Terraform user's private key as `SNOWFLAKE_PRIVATE_KEY`, then:
   ```bash
   cd infra/terraform && terraform init && terraform plan -out=tfplan && terraform apply tfplan
   ```
5. Generate two container-level SAS tokens on the `raw` container (a writer and a read-only reader for Snowflake) and put them in `.env`.
6. Create the stage and tables:
   ```bash
   python src/snowflake/create_stage.py
   python src/snowflake/create_raw_tables.py
   ```
7. Extract, then load:
   ```bash
   python src/extractors/s3_to_raw.py 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py orders 2026-10-01 2026-11-01   # repeat per table
   python src/extractors/sheets_to_raw.py 2026-12-11
   cd src/snowflake && python load_all.py --dry-run && python load_all.py
   ```
8. Build the models (a separate environment holding `requirements-dbt.txt`):
   ```bash
   export DBT_PRIVATE_KEY_PATH=~/.secrets/dbt_svc_key.p8
   cd dbt && dbt build --profiles-dir .
   ```
9. Run Airflow:
   - Put `AIRFLOW_UID` (output of `id -u`) and `AIRFLOW_ADMIN_PASSWORD` in `.env`.
   - Extract the `cde` profile from `~/.aws` into `~/.secrets/aws_credentials_cde` and `aws_config_cde`, so no other profiles are mounted.
   - Then:
   ```bash
   docker compose build
   docker compose up airflow-init
   docker compose up -d
   ```
   Airflow UI: http://localhost:8080. Mailpit inbox (alerts): http://localhost:8025.

> **Security:** `.env`, `*.tfvars`, `*.tfstate*`, `tfplan`, key files and tokens are git-ignored and excluded from the image by `.dockerignore`. Keys are mounted read-only at runtime, never baked into the image. SAS tokens expire and must be rotated; the reader token also lives in the Snowflake stage, so update both. Airflow's metadata database uses a fixed local password and is not exposed outside Compose. For real alerting, point the `AIRFLOW__SMTP__*` variables at a real SMTP server through `.env`.

## 6. How it works

**Raw layer:** an unmodified copy of each source plus load metadata, stored at `raw/<source>/<entity>/ds=YYYY-MM-DD/data.parquet`. Paths are deterministic, so rerunning a date overwrites the same file.

| Source | `ds` means | Strategy |
|---|---|---|
| S3 events and GPS | Event day | Copy files byte-for-byte |
| Postgres users, restaurants, orders, payments | Day of `updated_at` | Extract by `updated_at`, re-extracting a lookback window |
| Postgres order_items | Parent order's day | Loaded via the parent order |
| Postgres couriers, Google Sheets | Snapshot date | Full snapshot |

**Late data:** each run re-extracts the last two daily partitions plus the current one, so late-arriving rows are caught without overlaps.

**Loading:** the loader runs as a least-privilege Snowflake user (`LOADER_SVC`). Per partition, in one transaction, it checks that the file exists, deletes that file's rows, runs `COPY INTO`, checks the result (status, errors, row count) and commits only if everything is clean. Reruns never duplicate rows and a failed load rolls back. `load_all.py` loads every partition (or a date window), continues past a single failure, stops after five failures in a row, and reconciles table counts against the source totals. New source columns are added automatically; removed, renamed or retyped columns fail loudly. All raw timestamps are UTC (checked against Postgres).

**Access control:** `LOADER_SVC` (role `LOADER`) writes RAW, `DBT_SVC` (role `TRANSFORMER`) reads RAW and builds STAGING and MARTS, and `REPORTER` reads MARTS. Terraform uses a separate admin user that never enters the container.

**Orchestration (in progress):** one daily DAG runs a preflight check on the SAS token, extracts each source (one task per Postgres table), loads the touched partitions, then runs `dbt build`. Tasks retry twice, and a failure email is sent only once retries are exhausted. The data covers October 2026, so the DAG is demonstrated by replaying logical dates. Snapshot sources (Sheets, couriers) take a snapshot-date parameter that defaults to the existing partitions, so a replay rewrites the same files and raw totals stay stable. In production this would be the logical date.

**Idempotency evidence:** rerunning a partition load rewrites exactly its own rows. Orders for 15 Oct loaded 511 rows, and a rerun deleted and reloaded the same 511. The same holds for the S3 events. DAG-level reruns are still to be demonstrated.

## 7. Data model and tests

**Layers:** `RAW` (loaded as-is), `STAGING` (typed, cleaned, de-duplicated views, one per raw table, same grain), `MARTS` (business-ready tables).

**Staging rules:** keep the newest version of each key; GPS retries keep the earliest `received_at`; Sheets keep the latest snapshot; Google serial dates are converted; promo codes and statuses are trimmed and standardised; refund order ids have the `#` prefix stripped and are lowercased so they join to orders.

**Margin per order (`fct_order_margin`, one row per order):**
```
platform revenue = commission_rate x subtotal + delivery_fee - discount_amount
margin           = platform revenue - approved refunds - allocated courier cost
```
- The platform funds discounts, commission applies to the pre-discount subtotal, and gateway fees are excluded.
- Each order joins to the commission contract in force at `placed_at`.
- Delivered orders are calculated, cancelled orders are excluded, in-flight orders stay pending. Every order stays in the table with a `margin_status`, so totals reconcile (12,402 delivered, 1,098 cancelled, 2,000 in flight).
- Approved refunds are deducted; pending refunds are shown in a separate column.
- Courier cost: shifts cannot be matched to orders by time in this data, so each courier's total shift cost (hours x base hourly rate) is spread evenly across their delivered orders. Allocated cost equals total shift cost. Peak bonuses are excluded because "peak" is not defined in the data.

**Tests (54 nodes, all passing):** unique and not-null keys, accepted values, relationships (items, payments and refunds to orders; contracts to restaurants), and custom reconciliation tests: staging row counts equal raw, order total equals subtotal plus fee minus discount, the mart has the same row count as orders, allocated courier cost equals total shift cost, and every delivered order has exactly one successful payment.

## 8. CI/CD

TODO: lint on every push; on merge to `main`, build the image and push it to Docker Hub (`funmisho/cdebite-pipeline`), with credentials in GitHub Actions secrets.

## 9. Findings (re-verify before presenting)

- **Promotions don't behave as configured.** All five codes give about 10.3 to 10.5% off (about EUR 6.15), while the sheet defines 15%, 20%, 10%, 25% or a fixed EUR 5. Models use the order's own `discount_amount`.
- **Courier cost exceeds platform revenue.** Allocated courier cost is 291,888 against platform revenue of 207,157, giving a net margin of about -98,300 on delivered orders. Treat this as an estimate: shifts can't be matched to orders by time (only 19% of delivered orders fall inside any shift of their courier), the rate unit is assumed to be EUR per hour, and cost is spread over the whole month.
- **Payment friction.** 1,454 delivered orders (about 12%) needed a payment retry, and 2,925 payment attempts failed in total. All 1,098 cancelled orders had only failed payments yet already had a preparation timestamp. Whether preparation really starts before payment succeeds, or the data was generated that way, is unconfirmed.
- **Stuck orders.** 2,000 orders (about 13%) are in picked-up, preparing or placed status, spread evenly across all 31 days (51 to 88 per day), so this is not a month-end snapshot. All of them already have a successful payment, so they are stuck after payment.
- **Funnel drop-off can't be measured.** All 15,500 app sessions end in an order, so the event data holds only converting sessions. Capturing abandoned sessions would fix this.
- **Data quality.** 832 GPS pings were duplicated by retries (identical except for arrival time) and are removed in staging. Ten early funnel events are missing for five sessions that began just before the data window.
- **Refunds.** 662 tickets (336 approved, 326 pending), dated 1 Oct to 1 Nov, so some follow the last order date.
- **Credentials.** Database credentials are stored as a plain `String` in AWS SSM and should be a `SecureString`.

## 10. Limitations

- One month of static data; incremental behaviour is shown by replay.
- Shifts cannot be matched to orders by time; courier cost uses a whole-period allocation, and the hourly rate unit is unconfirmed.
- Gateway fees are not in the data, and "peak" for courier bonuses is undefined.
- Shift timestamps carry no time zone. Contract windows are whole calendar days compared with UTC order times, so orders placed in the last hour before midnight UTC on 16 Oct may get the old rate (about 20 orders); this is not corrected.
- Event data contains only converting sessions.
- Names, emails and phone numbers are carried in staging but kept out of the marts.
- The Snowflake trial and SAS tokens expire; no storage integration is possible on this account.
- Follow-ups after submission: rotate the storage account key, delete the Sheets key and Terraform key pair, drop the Terraform Snowflake user or its key.