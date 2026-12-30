resource "azurerm_resource_group" "main" {
  name     = "rg-gondola-dev"
  location = var.location
}

resource "azurerm_storage_account" "lake" {
  name                            = "stgondoladev01"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true
  allow_nested_items_to_be_public = false

  blob_properties {
    delete_retention_policy {
      days = 7
    }
    container_delete_retention_policy {
      days = 7
    }
  }

  # It holds days that the source no longer publishes.
  lifecycle {
    prevent_destroy = true
  }
}

resource "azurerm_storage_container" "lake" {
  name               = "lake"
  storage_account_id = azurerm_storage_account.lake.id

  lifecycle {
    prevent_destroy = true
  }
}

# Old days are only read to rebuild them. Landing is a second copy of bronze, so it goes to
# the cheapest online tier; both tiers charge a minimum stay (30 and 90 days).
resource "azurerm_storage_management_policy" "lake" {
  storage_account_id = azurerm_storage_account.lake.id

  rule {
    name    = "cold-landing"
    enabled = true
    filters {
      prefix_match = ["${azurerm_storage_container.lake.name}/landing/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cold_after_days_since_modification_greater_than = 7
      }
    }
  }

  rule {
    name    = "cool-bronze"
    enabled = true
    filters {
      prefix_match = ["${azurerm_storage_container.lake.name}/bronze/productos/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than = 30
      }
    }
  }
}

# Only for the token that publishes the dashboard. The secret itself is loaded by hand, so
# that its value never reaches the Terraform state.
resource "azurerm_key_vault" "main" {
  name                       = "kv-gondola-dev-01"
  resource_group_name        = azurerm_resource_group.main.name
  location                   = azurerm_resource_group.main.location
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
}
