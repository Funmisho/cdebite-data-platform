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

locals {
  roles = ["LOADER", "TRANSFORMER", "REPORTER"]

  schema_grants = {
    loader_raw      = { role = "LOADER",      schema = "RAW",     privs = ["USAGE"] }
    transformer_raw = { role = "TRANSFORMER", schema = "RAW",     privs = ["USAGE"] }
    transformer_stg = { role = "TRANSFORMER", schema = "STAGING", privs = ["USAGE", "CREATE TABLE", "CREATE VIEW"] }
    transformer_mrt = { role = "TRANSFORMER", schema = "MARTS",   privs = ["USAGE", "CREATE TABLE", "CREATE VIEW"] }
    reporter_mrt    = { role = "REPORTER",    schema = "MARTS",   privs = ["USAGE"] }
  }

  future_grants = {
    loader_raw_tables  = { role = "LOADER",      schema = "RAW",   type = "TABLES", privs = ["SELECT", "INSERT"] }
    trans_raw_tables   = { role = "TRANSFORMER", schema = "RAW",   type = "TABLES", privs = ["SELECT"] }
    report_mrt_tables  = { role = "REPORTER",    schema = "MARTS", type = "TABLES", privs = ["SELECT"] }
    report_mrt_views   = { role = "REPORTER",    schema = "MARTS", type = "VIEWS",  privs = ["SELECT"] }
  }
}

variable "dbt_svc_public_key"    { type = string }
variable "loader_svc_public_key" { type = string }

locals {
  service_users = {
    DBT_SVC    = { role = "TRANSFORMER", key = var.dbt_svc_public_key }
    LOADER_SVC = { role = "LOADER",      key = var.loader_svc_public_key }
  }
}

resource "snowflake_grant_privileges_to_account_role" "warehouse" {
  provider          = snowflake.secadmin
  for_each          = toset(local.roles)
  account_role_name = snowflake_account_role.roles[each.key].name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.cdebite_wh.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "database" {
  provider          = snowflake.secadmin
  for_each          = toset(local.roles)
  account_role_name = snowflake_account_role.roles[each.key].name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.cdebite.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "schema" {
  provider          = snowflake.secadmin
  for_each          = local.schema_grants
  account_role_name = snowflake_account_role.roles[each.value.role].name
  privileges        = each.value.privs
  on_schema {
    schema_name = "\"${snowflake_database.cdebite.name}\".\"${snowflake_schema.layers[each.value.schema].name}\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "future" {
  provider          = snowflake.secadmin
  for_each          = local.future_grants
  account_role_name = snowflake_account_role.roles[each.value.role].name
  privileges        = each.value.privs
  on_schema_object {
    future {
      object_type_plural = each.value.type
      in_schema          = "\"${snowflake_database.cdebite.name}\".\"${snowflake_schema.layers[each.value.schema].name}\""
    }
  }
}

resource "snowflake_service_user" "svc" {
  provider          = snowflake.secadmin
  for_each          = local.service_users
  name              = each.key
  default_role      = each.value.role
  default_warehouse = snowflake_warehouse.cdebite_wh.name
  rsa_public_key    = each.value.key
}

# UNVERIFIED: check the docs that snowflake_grant_account_role accepts user_name in your version
resource "snowflake_grant_account_role" "svc" {
  provider  = snowflake.secadmin
  for_each  = local.service_users
  role_name = snowflake_account_role.roles[each.value.role].name
  user_name = snowflake_service_user.svc[each.key].name
}