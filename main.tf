resource "azurerm_resource_group" "streamforge_project_rg" {
  name     = "rg-streamforge-project"
  location = "westeurope"

  tags = {
    environment = "development"
  }
}