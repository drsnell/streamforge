terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "4.56.0"
    }
  }
  backend "azurerm" {
    use_oidc             = true                                   # Can also be set via `ARM_USE_OIDC` environment variable.
    use_azuread_auth     = true                                   # Can also be set via `ARM_USE_AZUREAD` environment variable.
    tenant_id            = "2b5c3d61-8d5a-4775-afc7-c976c63493c8" # Can also be set via `ARM_TENANT_ID` environment variable.
    client_id            = "fbaf4444-c8a7-48e4-9ca6-cbc939b6fd47" # Can also be set via `ARM_CLIENT_ID` environment variable.
    storage_account_name = "ststreamforgetfstate2025"             # Can be passed via `-backend-config=`"storage_account_name=<storage account name>"` in the `init` command.
    container_name       = "tfstate"                              # Can be passed via `-backend-config=`"container_name=<container name>"` in the `init` command.
    key                  = "dev.terraform.tfstate"                # Can be passed via `-backend-config=`"key=<blob key name>"` in the `init` command.
  }
}

provider "azurerm" {
  features {}
  subscription_id = "aff622db-9467-4cac-b7fe-89c561ce7867"
}