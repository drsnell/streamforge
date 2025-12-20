resource "azurerm_resource_group" "streamforge_project_rg" {
  name     = "rg-streamforge-project"
  location = "westeurope"

  tags = {
    environment = "development"
  }
}

resource "azurerm_resource_group" "main" {
  location = var.rg_location
  name     = var.rg_name
  tags     = var.rg_tags
}

# This will trigger a vulnerability alert
resource "azurerm_network_security_group" "failing_nsg" {
  name                = "tf-appsecuritygroup"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name

  security_rule {
    source_port_range          = "any"
    destination_port_ranges    = ["3389"]
    source_address_prefix      = "0.0.0.0/0"
    destination_address_prefix = "*"
  }
}