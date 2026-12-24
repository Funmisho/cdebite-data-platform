# Decision Log

Statuses: **Accepted** (built and in use), **Draft** (built, but rests on unconfirmed points), **Open** (not decided).

| ID | Decision | Status |
|---|---|---|
| 001 | ADLS Gen2, Snowflake, Airflow, dbt | Accepted |
| 002 | Raw layer mirrors the source | Accepted |
| 003 | Event partitions and lookback | Accepted |
| 004 | GPS de-duplication | Accepted |
| 005 | Postgres incremental extraction | Accepted |
| 006 | Margin per order | Draft |
| 007 | Loading with SAS stage and COPY INTO | Accepted |
| 008 | Terraform state | Accepted |
| 009 | Raw paths | Accepted |
| 010 | SAS tokens | Accepted |
| 011 | Google Sheets service account | Accepted |
| 012 | Sheets raw layout | Accepted |
| 013 | Snowflake identity for Terraform | Accepted |
| 014 | Snowflake layout and access | Accepted |
| 015 | Raw tables, loader and schema changes | Draft |
| 016 | dbt engine | Accepted |
| 017 | Airflow runtime and alerting | Accepted |

## DL-001: ADLS Gen2, Snowflake, Airflow, dbt
**Accepted, 10 Dec**
- **Decision:** ADLS Gen2 as the lake and Snowflake (Azure Switzerland North) as the warehouse.
- **Why:** Databricks costs too much at this scale, Synapse is less flexible, and the AWS sandbox lacks Redshift permissions. It also shows cross-cloud integration.
- **Trade-off:** Two sets of credentials, data crossing clouds, and a time-limited Snowflake trial.

## DL-002: Raw layer mirrors the source
**Accepted, 9 Dec (updated 11 Dec)**
- **Decision:** No cleaning or de-duplication before staging. S3 files are copied byte for byte, with load metadata stored on the blob. Postgres and Sheets are written to Parquet with load metadata.
- **Why:** Raw is the audit trail and the source for backfills.

## DL-003: Event partitions and lookback
**Accepted, 9 Dec**
- **Evidence:** Over 31 GPS days, folders follow event time. Maximum arrival lag was 12 seconds.
- **Decision:** Runs are keyed by logical date and replace a lookback window (N = 2). S3 LastModified is ignored because it records copy time.

## DL-004: GPS de-duplication
**Accepted**
- **Evidence:** 80,073 rows, 79,241 ids, 832 pairs. No pair crosses partitions, and payloads are identical apart from arrival time.
- **Decision:** In staging, keep the earliest `received_at`, then the source file name as a tie-break.

## DL-005: Postgres incremental extraction
**Accepted, 9 Dec**
- **Decision:** `users`, `restaurants`, `orders` and `payments` by `updated_at`; `order_items` through its parent order; `couriers` as a full snapshot.
- **Assumption:** Items never change after their order's last update (they have no `updated_at`).
- **Verified:** Backfill counts match the source. No orphan items.

## DL-006: Margin per order
**Draft, 10 to 20 Dec**
- **Formula:** commission rate x subtotal + delivery fee - discount - approved refunds - courier cost.
- **Scope:** One row per order. Delivered orders are calculated, cancelled ones excluded, in-flight ones pending.
- **Courier cost:** Shifts cannot be matched to orders by time (only 19% of delivered orders fall inside one), so each courier's total shift cost is spread over their delivered orders.
- **Assumptions:** The platform funds discounts; gateway fees and peak bonuses are excluded; pending refunds are shown but not deducted.
- **Result:** Revenue 207,157; refunds 13,592; courier cost 291,888; margin -98,324.
- **Unconfirmed:** Courier rate unit (assumed EUR per hour). Contract dates are compared with UTC order times, which can affect orders around 16/17 October.

## DL-007: Loading with SAS stage and COPY INTO
**Accepted, 10 Dec**
- **Decision:** External stage with a read-only SAS token, loading into native tables.
- **Why:** A storage integration needs Azure admin consent. Native tables also query faster than external ones.
- **Trade-off:** The token expires and must be rotated.

## DL-008: Terraform state
**Accepted, 10 Dec**
- **Decision:** The state storage is created once by `infra/bootstrap/bootstrap.sh`, with versioning on and public access off. Terraform cannot create the storage its own state depends on.

## DL-009: Raw paths
**Accepted, 11 Dec**
- **Decision:** `raw/<source>/<entity>/ds=YYYY-MM-DD/data.parquet`, overwritten on rerun.
- **Meaning of `ds`:** S3, event day. Postgres incremental tables, day of `updated_at`. Couriers and Sheets, snapshot date.
- **Consequences:** `ds` is a loading key, not a business date. Staging keeps the latest version of each row. Empty days are written as zero-row files.

## DL-010: SAS tokens
**Accepted, 11 Dec**
- **Decision:** Two account-key SAS tokens on `raw`: writer (`racwdl`) and reader (`rl`), expiring 10 Jan 2027. A preflight task warns within 7 days of expiry and fails once expired.
- **Why:** User delegation SAS lasts at most 7 days.
- **Trade-off:** Tokens can only be revoked by rotating the account key. Rotating the reader also means updating the Snowflake stage.

## DL-011: Google Sheets service account
**Accepted, 11 Dec**
- **Decision:** A service account with no IAM roles, Viewer access to four sheets and a read-only scope. The key is mounted at runtime, never built into the image.
- **Why:** Personal OAuth needs browser approval and exposes all of Drive.

## DL-012: Sheets raw layout
**Accepted, 11 Dec**
- **Decision:** Store unformatted values (dates stay as serial numbers) and convert in staging.
- **Verified:** Row counts 662, 240, 5 and 3,472 match the sheets.
- **Open:** Shift timestamps have no time zone.

## DL-013: Snowflake identity for Terraform
**Accepted, 13 Dec**
- **Decision:** Key-pair service user `TF_SERVICE` with SYSADMIN and SECURITYADMIN. The table and stage scripts also use it.
- **Risk:** The key has no passphrase and is close to full admin.

## DL-014: Snowflake layout and access
**Accepted, 14 Dec**
- **Decision:** `RAW`, `STAGING` and `MARTS` schemas; `LOADER`, `TRANSFORMER` and `REPORTER` roles; separate loader and dbt users.
- **Not in Terraform:** The stage (keeps the SAS token out of state) and raw tables (schema evolution would show as drift). Both are scripted.

## DL-015: Raw tables, loader and schema changes
**Draft, 14 to 21 Dec**
- **Tables:** 12, created by script from inferred schemas, with numeric precision widened to 38. `LOADER` also gets `DELETE` and `EVOLVE SCHEMA` on each.
- **Load:** One transaction per file: check it exists, delete its rows, `COPY INTO` with `FORCE = TRUE`, verify, commit or roll back.
- **Verified:** 742 partitions loaded; reruns for Postgres and S3 did not duplicate rows; order timestamps match Postgres in UTC.
- **Limit:** Checks compare the table with what was read, so an unexpectedly empty file passes.
- **Schema changes:** New columns are added automatically. Behaviour for removed, renamed or retyped columns is untested: matching by name may load NULLs instead of failing. No schema alert is built.

## DL-016: dbt engine
**Accepted, 21 Dec**
- **Decision:** dbt-core 1.12.8 and dbt-snowflake 1.12.6, pinned, in their own virtual environment in the image.
- **Evidence:** 54 of 54 nodes passed (12 views, 1 table, 41 tests).

## DL-017: Airflow runtime and alerting
**Accepted, 22 Dec**
- **Decision:** Docker Compose with LocalExecutor and Airflow 3.0.6. Services share a JWT secret. Failure emails go to Mailpit through a DAG callback. Snapshot dates are DAG parameters.
- **Evidence:** Green end-to-end run, identical repeat runs, and an alert from a real failure.
- **Trade-off:** Single machine. A real mail server needs code changes.

## Open questions
- All 1,098 cancelled orders have a preparation time but no successful payment. Does preparation start before payment, or is this how the data was generated?
- 2,000 paid orders are still in flight, spread across the month. Why?

## Follow-ups
- Rotate the storage account key (this replaces both SAS tokens).
- Delete the Sheets key and remove `TF_SERVICE` or its key once no more changes are needed.
- Store the Supabase credentials as an SSM `SecureString`.