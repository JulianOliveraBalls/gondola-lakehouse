# Every service uses its managed identity and gets the smallest role that works.
locals {
  data_factory = azurerm_data_factory.main.identity[0].principal_id
  daily_job    = azurerm_container_app_job.daily.identity[0].principal_id
  owner        = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "data_factory_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.data_factory
}

resource "azurerm_role_assignment" "data_factory_job" {
  scope                = azurerm_container_app_job.daily.id
  role_definition_name = "Container Apps Jobs Operator"
  principal_id         = local.data_factory
}

resource "azurerm_role_assignment" "job_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.daily_job
}

resource "azurerm_role_assignment" "job_secrets" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = local.daily_job
}

resource "azurerm_role_assignment" "owner_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = local.owner
}

resource "azurerm_role_assignment" "owner_secrets" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = local.owner
}
