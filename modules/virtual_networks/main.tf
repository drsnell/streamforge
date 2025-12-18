resource "azurerm_virtual_network" "example" {
  name                = "example-network"
  location            = var.location
  resource_group_name = var.resource_group_name
  address_space       = ["10.0.0.0/16"]

  subnet {
    name             = "subnet1"
    address_prefixes = ["10.0.0.0/18"]
  }

  subnet {
    name             = "subnet2"
    address_prefixes = ["10.0.64.0/18"]
  }

  subnet {
    name             = "subnet3"
    address_prefixes = ["10.0.128.0/18"]
  }

  subnet {
    name             = "subnet4"
    address_prefixes = ["10.0.192.0/18"]
  }

  tags = {
    environment = "development"
  }
}