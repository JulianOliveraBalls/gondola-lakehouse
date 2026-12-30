terraform {
  required_version = ">= 1.11"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }

  # The container of the state is the only thing created by hand: Terraform cannot keep its
  # state in something it has not created yet. The state is never in the repo.
  backend "azurerm" {
    storage_account_name = "stgondoladev01"
    container_name       = "tfstate"
    key                  = "gondola-dev.tfstate"
    use_azuread_auth     = true
  }
}

# The subscription comes from ARM_SUBSCRIPTION_ID and the credentials from `az login`.
provider "azurerm" {
  storage_use_azuread = true
  features {}
}

data "azurerm_client_config" "current" {}
