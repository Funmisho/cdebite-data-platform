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

## Data findings (for the insights section)
- Promo discounts actually applied are about 10.3-10.5% for all five codes, unlike the sheet (15% or a fixed 5).
- 1,098 cancelled orders (about 7%) had only failed payments, yet all had `preparing_at` set.
- 2,000 orders are in intermediate states. To check: are they spread across October (stuck) or at month-end (snapshot)?
- 1,454 delivered orders needed a payment retry (about 12%).
- `app_events` day 1 shows one complete journey per order and no abandoned sessions. Verify across the month before drawing funnel conclusions.
- Supabase credentials are stored as a plain `String` SSM parameter, not a `SecureString`.