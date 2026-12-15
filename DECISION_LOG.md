# Decision Log

Each entry has a status (Accepted, Draft or Open), the context, the options considered, the decision, the reasoning and what follows from it.

## DL-001: Platform is ADLS Gen2 + Snowflake, with Airflow and dbt
- **Date / status:** 10 Dec 2026, Accepted
- **Context:** Sources are in AWS (S3 Parquet), Supabase Postgres and Google Sheets. The AWS sandbox account has limited permissions. An Azure for Students subscription is available, restricted to francecentral, southafricanorth, austriaeast, switzerlandnorth and uaenorth.
- **Options:** Databricks (needs a workspace to manage external tables, which costs too much for this scale); Azure Synapse (limited, and less flexible than Snowflake); all-AWS with Redshift (needs permissions the sandbox does not give).
- **Decision:** ADLS Gen2 as the data lake and Snowflake as the warehouse. Proposed Snowflake region: Azure Switzerland North (cannot be changed after sign-up).
- **Why:** Snowflake is more flexible than Synapse, and a cross-platform design (AWS to Azure to Snowflake) demonstrates integration across clouds.
- **Consequences:** Two sets of credentials and data crossing clouds. The Snowflake trial runs 30 days from sign-up, so sign up only when needed.

## DL-002: Raw layer is an unmodified copy of each source
- **Date / status:** 9 Dec 2026, Accepted
- **Decision:** Raw data is stored as Parquet in ADLS exactly as received, plus load metadata (load time). No cleaning, renaming or de-duplication before the staging layer.
- **Why:** It is the source of truth and the audit trail. If transformation logic changes, we can backfill from it.
- **Consequences:** Duplicates and messy values (for example mixed-case promo codes) stay in raw and are fixed in dbt staging.
- **Open sub-question:** For the S3 files, do we rewrite them with metadata columns, or copy them untouched and record the metadata elsewhere?
**Update 2026-12-11 (Draft):** S3 files are copied byte-for-byte to
`raw/s3/<entity>/ds=<event day>/data.parquet`. Load metadata (source key, ETag, load time)
is stored as blob metadata, not columns. Sheets files (no source file exist) carry
`_source_sheet_id`, `_ds`, `_loaded_at` columns (DL-012).

## DL-003: Partitioning and incremental pattern for S3 events
- **Date / status:** 9 Dec 2026, Accepted (lookback size N still open)
- **Evidence:** Across all 31 GPS days, `ping_timestamp` never falls outside its folder's day, so folders follow event time. `received_at` falls outside it on a few days. Maximum lag is 12 seconds. All S3 files share one upload timestamp (25 Nov).
- **Decision:** Each run is keyed by Airflow's logical date and reloads a rolling lookback window of partitions, replacing them rather than appending (idempotent). S3 LastModified is not used as a watermark, because it records the copy time, not the event time.
- **Why a lookback:** A run for day N starts at midnight, but pings from the last seconds of N can arrive after it.
- **Open:** value of N (configurable).

## DL-004: De-duplication rule for retried events
- **Date / status:** 9 Dec 2026, Open
- **Evidence:** 832 duplicate `ping_id`s in 80,073 GPS rows (about 1%), all within the same folder, differing only in `received_at`.
- **Options:** Keep earliest `received_at` (first time the platform saw the ping) or latest (a retry may carry corrected fields).
- **Current lean:** Latest, because retries can carry corrected data. Counter-evidence: payloads here are identical, so the choice only affects `received_at`; earliest was recommended for GPS.
- **Rule when decided:** Applied in staging, never in raw, with a deterministic tie-break.

## DL-005: Incremental extraction from Postgres
- **Date / status:** 9 Dec 2026, Accepted (validate during build)
- **Decision:** `users`, `restaurants`, `orders` and `payments` are extracted by `updated_at` with a lookback. `order_items` is loaded through its parent order's `updated_at` (0 items were created after their order's last update, so items are treated as immutable; this is an assumption, since items have no `updated_at`). `couriers` (150 rows, no `updated_at`) is a full snapshot every run, and changes are detected downstream.
- **Constraints:** The connection is read-only. Credentials come from the SSM parameter `/production/supabase/database/credentials`.
- Verified 2026-12-12: no null updated_at in users, restaurants, orders, payments. Backfills reconciled to source: users 2,000, orders 15,500, payments 17,327, restaurants 120.
- orphan check: 0 order_items without a parent order

## DL-006: Net contribution margin definition, v0.1
- **Date / status:** 10 Dec 2026, Draft
- **Formula so far:** platform revenue = commission_pct x subtotal_amount + delivery_fee - discount_amount. Margin = platform revenue - approved refunds - allocated courier cost.
- **Assumptions:** The platform funds discounts (the contracts sheet has no discount-sharing term). Commission applies to the pre-discount subtotal. The delivery fee is platform revenue. Gateway fees are excluded (not in the data). The onboarding fee is a one-off at restaurant level, not per order.
- **Order eligibility:** Delivered orders with a successful payment are counted. Cancelled orders (only failed payments, never captured) are excluded. In-flight orders (placed, preparing, picked_up) are pending until delivered. Every order stays in the fact table with a `margin_status` and reason so totals reconcile to source.
- **Open:** courier cost allocation, the definition of "peak", refund treatment.

## DL-007: How data is loaded into Snowflake
- **Date / status:** 10 Dec 2026, Accepted
- **Options:** External tables over ADLS, or an external stage with a SAS token plus COPY INTO native tables.
- **Context:** A storage integration needs Azure administrative approval (a consent link plus a role assignment), and Entra ID returned 401 for this user. Automatic external-table refresh also needs Event Grid and a notification integration.
- **Decision:** External stage authenticated with a SAS token, loading with COPY INTO into native raw tables.
- **Why:** It works without tenant-admin rights, Snowflake keeps a record of which files it has loaded, and native tables query faster than re-reading Azure every time.
- **Consequences:** The SAS token expires and must be rotated. It is stored as a secret, never in Git. Re-delivered files need an explicit re-load step (see DL-003).

## DL-008: Terraform state backend
- **Date / status:** 10 Dec 2026, Accepted
- **Decision:** The storage account holding Terraform state is created once with the Azure CLI, because Terraform cannot create the storage its own state depends on. The commands are kept in the repo, and everything else is provisioned by Terraform. State storage account created in switzerlandnorth with blob versioning on and public blob access off; commands kept in infra/bootstrap/bootstrap.sh.

## DL-009: Raw layer path convention and lookback
- **Date / status:** 11 Dec 2026, Accepted
- **Decision:** Every source lands at `raw/<source>/<entity>/ds=YYYY-MM-DD/` with one deterministically named file per partition. `ds` is the UTC day and the Airflow logical date.
- **Meaning of ds:** S3 events = event day. Postgres incremental tables = the day of the row's `updated_at`. Couriers and sheets = snapshot date.
- **Lookback (Option A):** Each run re-extracts and overwrites the last N+1 daily partitions (default N = 2, configurable). Each row version lives in exactly one partition, so partitions never overlap. Late commits are caught, and a rerun overwrites identical files.
- **Why:** One convention for all sources, no redundancy across folders, and idempotent reruns. No run ids or timestamps appear in paths.
- **Consequences:** `ds` is a loading key, not a business date. Snapshots are reduced to the latest per key downstream. Postgres `ds` partitions can contain several versions of one row across days, and staging keeps the latest by `updated_at`.
- The first backfill must cover each table's full updated_at range (restaurants 2025-11-05 onward, users from 2026-04-04, orders through 2026-11-01). Sum-equals-source holds only for that initial load, since later runs create older versions of changed rows. Empty days are written as zero-row files so stale partitions get replaced.

## DL-010: Storage access via account-key SAS tokens (two scoped tokens)
**Status:** Accepted
**Date:** 2026-12-11

**Context:** The pipeline writes to ADLS (`raw` container) and Snowflake reads from it
(DL-007). Snowflake cannot use a storage integration because that needs Azure admin
consent, which my Entra access doesn't allow. User delegation SAS is capped at 7 days;
the project runs to 23 Dec and I want margin.

**Decision:** Two container-level SAS tokens signed with the account key, 30-day expiry
(expires 2027-01-10):
- Writer (`racwdl`): pipeline extractors. `d` is needed because DL-009 overwrites partitions.
- Reader (`rl`): Snowflake stage only.
Tokens live in a git-ignored `.env` (mode 600); `.env.example` documents the names.

**Verified:** writer upload succeeded; reader upload and delete were blocked; reader list worked.

**Trade-offs / risks:**
- Account-key SAS can't be revoked individually; the only revocation is rotating the
  account key, which kills both tokens.
- Reader token is stored inside Snowflake's stage definition, so its scope matters most:
  without `w`/`d`, a bad `COPY INTO ... PURGE = TRUE` cannot delete raw files.
- Shared key access must stay enabled on the account.

**Follow-ups:** rotate the account key after submission; revisit with managed identity or
a storage integration if admin consent becomes available.
- Preflight task at the start of the DAG reads `se=` from both tokens in `.env`: warn once
  when < 7 days remain, fail (retries=0) only when expired, with a message naming the token
  and pointing to DL-010.
- Rotating the reader token means updating `.env` AND running `ALTER STAGE` in Snowflake.
- Rotate the account key after submission (kills both tokens).

## DL-011: Google Sheets access via read-only service account
**Status:** Accepted
**Date:** 2026-12-11

**Context:** Airflow must read four Google Sheets unattended. Personal OAuth needs a
browser approval, can lapse silently, and acts with all of my Drive access.

**Decision:** Service account `cdebite-sheets-reader` with no IAM roles. The four sheets
(copies in my personal Google account, so snapshots of the originals) are shared with it
as Viewer. Code uses the `spreadsheets.readonly` scope. The JSON key lives in
`~/.secrets/` (mode 600), outside the repo, and will be mounted into the container at
runtime, never baked into the image.

**Notes:** The first project was created under an organisation, whose policy blocked key
creation. I recreated it with no organisation.

**Trade-offs / risks:** The key has no expiry by default. A leak exposes only four
read-only sheets. Revocation = delete the key in the Cloud console (account and sharing stay).

**Follow-ups:** Delete the key after submission. Sheets are snapshots, so a changed source
is not picked up automatically.

## DL-012: Sheets raw layout
**Status:** Accepted (time-zone question still Open)
**Date:** 2026-12-11

**Decision:** `raw/sheets/<entity>/ds=<snapshot date UTC>/data.parquet`, overwritten on
rerun (DL-009). Values stored as returned by the API with UNFORMATTED_VALUE, so dates
remain serial numbers. Conversion happens in staging. Added columns: `_source_sheet_id`,
`_ds`, `_loaded_at`.

**Why:** Formatted values depend on display format and locale (e.g. `3:00:00` unpadded
sorts wrongly as a string). Serials are unambiguous.

**Verified:** row counts 662/240/5/3,472 match the sources; reader token can read them.

**Open:** time zone of shift timestamps (Portugal clocks change 25 Oct 2026); contract
window join on 16 Oct; refund `order_id` duplicates after normalising.

## DL-013: Snowflake identity for Terraform
**Status:** Accepted
**Date:** 2026-12-13

**Decision:** Service user `TF_SERVICE`, key-pair auth (no password), roles SYSADMIN
(databases, schemas, warehouses) and SECURITYADMIN (roles, grants). Private key in
`~/.secrets/` (mode 600, no passphrase). Two provider aliases in Terraform, one per role.
Custom roles (LOADER, TRANSFORMER) are granted to SYSADMIN so it can manage their objects.
Raw tables are created by Terraform; LOADER gets INSERT/SELECT only.

**Risks:** SECURITYADMIN can create users and grant any role except ACCOUNTADMIN, so a
leaked key is close to full admin. Key has no passphrase.

**Follow-ups:** drop TF_SERVICE or its public key after submission.

## DL-014: Snowflake layout and access design
**Status:** Accepted
**Date:** 2026-12-14

**Decision:** Database `CDEBITE`; schemas `RAW`, `STAGING`, `MARTS` (same names as the lake
layers). Warehouse `CDEBITE_WH` (X-Small, auto-suspend 60 s). Roles `LOADER`, `TRANSFORMER`,
`REPORTER`, each granted to SYSADMIN. Two service users, one for loading and one for dbt
(separation of concerns). Terraform manages: database, schemas, warehouse, roles, role grants
and privilege grants, including future grants (26 resources, 2 applies).
Not in Terraform, created by script: the external stage (so the SAS token never enters
Terraform state, DL-007/DL-010) and the raw tables (schema evolution adds columns outside
Terraform, which would otherwise show as drift; see DL-015).

**Verified:** 11 + 15 resources applied, 0 destroyed; objects checked in Snowsight; stage lists
files; token masked in query history.

**Trade-offs:** stage and raw tables are outside version control and can drift. Scripts are
committed, so they can be rebuilt.

## DL-015: Raw tables in Snowflake and schema-change policy
**Status:** Draft
**Date:** 2026-12-14

**Decision:** One table per entity in `CDEBITE.RAW` (12 tables), created by script from
INFER_SCHEMA, owned by SYSADMIN. Numeric columns keep the inferred scale but use precision 38,
because precision in the parquet files varies with each day's values. All raw timestamps are
UTC (stored as TIMESTAMP_NTZ). Every table gets `_SF_SOURCE_FILE` and `_SF_LOADED_AT`; `ds` comes
from the file path for sources without a `_ds` column (S3).
Columns are matched by name (`MATCH_BY_COLUMN_NAME`), not position.

**Schema-change policy:** new column = load succeeds, schema evolves, alert; removed or
renamed column = load fails loudly; type change = load fails loudly. Schema evolution is
enabled per table; the loading role needs EVOLVE SCHEMA or OWNERSHIP, and enabling it needs
OWNERSHIP or ALTER (confirmed in Snowflake docs 2026-12-14).

**Load pattern:** per ds, in one transaction: delete that ds's rows, then COPY INTO.
Reason: rewritten files may be skipped as already loaded, and FORCE = TRUE alone would
duplicate surviving rows and leave stale ones.

**Resolved:** EVOLVE SCHEMA is granted per table by the creation script (not as a
future grant). `event_properties` (app_events) stays VARCHAR in raw, because converting to
VARIANT at load would fail the load on malformed JSON, and ON_ERROR = CONTINUE would silently
drop rows. It is parsed with TRY_PARSE_JSON in staging, with a flag and a dbt test.
**Still open:** whether a rewritten file at the same path is skipped (to test); the timestamp
check against Postgres.

## Data findings (for the insights section)
- Promo discounts actually applied are about 10.3-10.5% for all five codes, unlike the sheet (15% or a fixed 5).
- 1,098 cancelled orders (about 7%) had only failed payments, yet all had `preparing_at` set.
- 2,000 orders are in intermediate states. To check: are they spread across October (stuck) or at month-end (snapshot)?
- 1,454 delivered orders needed a payment retry (about 12%).
- `app_events` day 1 shows one complete journey per order and no abandoned sessions. Verify across the month before drawing funnel conclusions.
- Supabase credentials are stored as a plain `String` SSM parameter, not a `SecureString`.