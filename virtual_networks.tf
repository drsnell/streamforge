module "virtual_network" {
  source              = "./modules/virtual_networks"
  location            = azurerm_resource_group.streamforge_project_rg.location
  resource_group_name = azurerm_resource_group.streamforge_project_rg.name
}