terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "4.56.0"
    }
  }
  backend "azurerm" {
    use_oidc             = true
    #tenant_id            = var.tenant_id
    #client_id            = var.client_id
    resource_group_name  = "rg-streamforge-state-identity"
    subscription_id      = "aff622db-9467-4cac-b7fe-89c561ce7867"
    storage_account_name = "ststreamforgetfstate2025"
    container_name       = "tfstate"
    key                  = "dev.terraform.tfstate"
  }
}

provider "azurerm" {
  features {}
  subscription_id = "aff622db-9467-4cac-b7fe-89c561ce7867"
}