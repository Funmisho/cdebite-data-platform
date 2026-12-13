# Auth: organisation/account/user are identifiers, not secrets.
# The private key comes from the SNOWFLAKE_PRIVATE_KEY env var and is never written here.
provider "snowflake" {
  alias             = "sysadmin"
  organization_name = "XRTTWXX"
  account_name      = "NF83026"
  user              = "TF_SERVICE"
  authenticator     = "SNOWFLAKE_JWT"
  role              = "SYSADMIN"
}

provider "snowflake" {
  alias             = "secadmin"
  organization_name = "XRTTWXX"
  account_name      = "NF83026"
  user              = "TF_SERVICE"
  authenticator     = "SNOWFLAKE_JWT"
  role              = "SECURITYADMIN"
}

# --- SYSADMIN: database, schemas, warehouse ---
resource "snowflake_database" "cdebite" {
  provider = snowflake.sysadmin
  name     = "CDEBITE"
}

resource "snowflake_schema" "layers" {
  provider = snowflake.sysadmin
  for_each = toset(["RAW", "STAGING", "MARTS"])
  database = snowflake_database.cdebite.name
  name     = each.key
}

resource "snowflake_warehouse" "cdebite_wh" {
  provider            = snowflake.sysadmin
  name                = "CDEBITE_WH"
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = "true"
  initially_suspended = true
}

# --- SECURITYADMIN: roles, and handing them up to SYSADMIN ---
resource "snowflake_account_role" "roles" {
  provider = snowflake.secadmin
  for_each = toset(["LOADER", "TRANSFORMER", "REPORTER"])
  name     = each.key
}

resource "snowflake_grant_account_role" "to_sysadmin" {
  provider         = snowflake.secadmin
  for_each         = snowflake_account_role.roles
  role_name        = each.value.name
  parent_role_name = "SYSADMIN"
}