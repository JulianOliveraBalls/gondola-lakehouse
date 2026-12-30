resource "azurerm_log_analytics_workspace" "main" {
  name                = "log-gondola-dev"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  sku                 = "PerGB2018"
  retention_in_days   = 30
}

resource "azurerm_container_app_environment" "main" {
  name                       = "cae-gondola-dev"
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  logs_destination           = "log-analytics"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id

  workload_profile {
    name                  = "Consumption"
    workload_profile_type = "Consumption"
  }
}

# Data Factory starts it once a day, so it has no schedule of its own.
resource "azurerm_container_app_job" "daily" {
  name                         = "caj-gondola-daily"
  resource_group_name          = azurerm_resource_group.main.name
  location                     = azurerm_resource_group.main.location
  container_app_environment_id = azurerm_container_app_environment.main.id
  workload_profile_name        = "Consumption"
  replica_timeout_in_seconds   = 7200
  replica_retry_limit          = 0

  manual_trigger_config {
    parallelism              = 1
    replica_completion_count = 1
  }

  identity {
    type = "SystemAssigned"
  }

  secret {
    name                = "github-dashboard-token"
    identity            = "System"
    key_vault_secret_id = "${azurerm_key_vault.main.vault_uri}secrets/github-dashboard-token"
  }

  template {
    container {
      name   = "daily"
      image  = "ghcr.io/${lower(var.github_repository)}:latest"
      cpu    = 4
      memory = "8Gi"

      env {
        name  = "GONDOLA_LAKE_URL"
        value = trimsuffix(azurerm_storage_account.lake.primary_blob_endpoint, "/")
      }
      env {
        name        = "GH_TOKEN"
        secret_name = "github-dashboard-token"
      }
      env {
        name  = "GH_REPO"
        value = var.github_repository
      }
    }
  }
}
