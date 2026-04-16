locals {
  env_name = "test2"
  rg_name  = module.config.rg_name[local.env_name]
}

data "azurerm_resource_group" "rg" {
  name = local.rg_name
}

