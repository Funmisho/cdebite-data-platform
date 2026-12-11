output "lake_storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "lake_blob_endpoint" {
  value = azurerm_storage_account.lake.primary_blob_endpoint
}
