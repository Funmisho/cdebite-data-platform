# CDEBite Unified Data Platform

[![CI](https://github.com/Funmisho/cdebite-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Funmisho/cdebite-data-platform/actions/workflows/ci.yml)
[![CD](https://github.com/Funmisho/cdebite-data-platform/actions/workflows/cd.yml/badge.svg)](https://github.com/Funmisho/cdebite-data-platform/actions/workflows/cd.yml)

A data platform for **CDEBite**, a Lisbon-based food delivery company. It brings Postgres, S3 and Google Sheets data into one tested Snowflake warehouse.

![Architecture](docs/images/architecture.jpeg)

## The problem

CDEBite's data is split across disconnected tools, which hides key answers from leadership.

| Question | Delivered | Still to do |
|---|---|---|
| Is each order profitable? | Margin per order | Confirm the courier cost unit |
| Why are orders late or cancelled? | Order, GPS and shift data cleaned in one place | Delay model |
| Do promotions and the app funnel work? | Promo discounts checked against orders | Repeat-use and funnel models |
| Can the data be trusted? | De-duplication, tests, safe reruns, alerts | Monitoring beyond email |

## Tools

| Tool | Why |
|---|---|
| Python | Full control over incremental extraction |
| Azure Data Lake Gen2 | Low-cost Parquet raw layer |
| Snowflake | Simple to run at this scale |
| dbt | SQL models with built-in tests |
| Airflow 3 | Scheduling, retries and alerts |
| Terraform | Reproducible infrastructure, remote state in Azure Blob |
| Docker and GitHub Actions | One image, linted, built and pushed automatically |

## Project structure
 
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

## How it works

The `cdebite_daily` DAG runs a token check, extracts each source, loads Snowflake, then runs `dbt build`.

- **Incremental:** each run covers its date and the two days before, to catch late data.
- **Idempotent:** files have fixed paths and each load replaces its own rows. Repeat runs gave identical table counts and mart fingerprint.
- **Alerts:** tasks retry twice (the token check does not). A final failure sends an email.
- **Least privilege:** separate Snowflake roles load, transform and report.

![Successful DAG run](docs/images/dag-success.png)
![Failure alert email](docs/images/failure-alert.png)

## Data model

`RAW` (as loaded) → `STAGING` (12 cleaned views) → `MARTS` (`fct_order_margin`, one row per order).

```
margin = commission x subtotal + delivery fee - discount - approved refunds - courier cost
```

Only delivered orders are calculated. Courier shifts can't be matched to orders by time, so each courier's shift cost is spread evenly over their deliveries. Tests check keys, relationships and totals against the source.

## CI/CD

CI lints every push and pull request. CD runs on `main`, then builds and pushes `funmisho/cdebite-pipeline` to Docker Hub.

![CI/CD runs](docs/images/ci-cd.png)

## Key findings

| Finding | Recommendation |
|---|---|
| Every promo code gives about 10% off, unlike the campaign sheet | Check the promo engine |
| Estimated courier cost (€291,888) exceeds platform revenue (€207,157) | Link shifts to orders and confirm the rate unit |
| 2,000 paid orders never reach delivery | Alert on stuck orders |
| About 12% of delivered orders needed a payment retry | Review failure reasons |
| Every app session ends in an order | Capture abandoned sessions |

## Run it

**You need:** Azure CLI, Terraform, Python 3.12, Docker Compose, AWS access (profile `cde`), a Snowflake account and a Google service account with access to the sheets.

<details>
<summary><b>Setup steps</b></summary>

1. Create a virtual environment, run `pip install -r requirements.txt` and copy `.env.example` to `.env`.
2. Run `infra/bootstrap/bootstrap.sh` once, then put the storage account name in `infra/terraform/backend.tf`.
3. Create key pairs for the Terraform, dbt and loader users in `~/.secrets`. Put public keys in `terraform.tfvars`.
4. Export the Terraform private key as `SNOWFLAKE_PRIVATE_KEY`, then run `terraform init` and `terraform apply` in `infra/terraform`.
5. Add writer and read-only SAS tokens to `.env`.
6. Run `create_stage.py`, then `create_raw_tables.py`, from the repo root (both in `src/snowflake/`).
7. Backfill:
   ```bash
   python src/extractors/s3_to_raw.py 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py users 2026-04-04 2026-11-01
   python src/extractors/postgres_to_raw.py restaurants 2025-11-05 2026-11-01
   python src/extractors/postgres_to_raw.py orders 2026-10-01 2026-11-01
   python src/extractors/postgres_to_raw.py order_items 2026-10-01 2026-11-01
   python src/extractors/postgres_to_raw.py payments 2026-10-01 2026-10-31
   python src/extractors/postgres_to_raw.py couriers 2026-12-12
   python src/extractors/sheets_to_raw.py 2026-12-11
   (cd src/snowflake && python load_all.py)
   ```
8. In `.env`, set `AIRFLOW_UID`, `AIRFLOW_ADMIN_PASSWORD` and `AIRFLOW_JWT_SECRET`.
9. Put the `cde` AWS profile in `~/.secrets/aws_credentials_cde` and `aws_config_cde`, and the Google key in `cdebite-sheets-reader.json`.
10. Start Airflow:
    ```bash
    docker compose build
    docker compose up -d
    docker compose exec airflow-scheduler airflow dags unpause cdebite_daily
    docker compose exec airflow-scheduler airflow dags trigger cdebite_daily --logical-date 2026-10-15T00:00:00+00:00
    ```

Airflow: http://localhost:8080. Alert inbox: http://localhost:8025.

</details>


## Limitations

- One month of static data (October 2026), so incremental runs are replays.
- Margin is an estimate: the courier rate is assumed to be EUR per hour.
- Terraform does not manage the state storage, Snowflake stage, raw tables, SAS tokens or Google service account.