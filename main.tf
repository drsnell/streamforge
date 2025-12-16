resource "azurerm_resource_group" "example" {
  name     = "testResourceGroup1"
  location = "westeurope"

  tags = {
    environment = "Production"
  }
}