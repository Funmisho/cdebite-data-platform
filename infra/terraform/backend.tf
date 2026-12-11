terraform {
  backend "azurerm" {
    resource_group_name  = "rg-cdebite-tfstate"
    storage_account_name = "stcdebitetf3088823316"
    container_name       = "tfstate"
    key                  = "cdebite.tfstate"
    use_azuread_auth     = true
  }
}