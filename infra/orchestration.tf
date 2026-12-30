locals {
  github = split("/", var.github_repository)
}

# The pipelines, datasets and triggers live in /adf, which Data Factory reads from GitHub.
resource "azurerm_data_factory" "main" {
  name                = "adf-gondola-dev"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  identity {
    type = "SystemAssigned"
  }

  github_configuration {
    account_name    = local.github[0]
    repository_name = local.github[1]
    branch_name     = "main"
    root_folder     = "/adf"
    git_url         = "https://github.com"
  }
}
