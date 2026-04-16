
module "config" {
  source = "../../modules/config"
}

locals {
  env_name = "dev"
  rg_name  = module.config.rg_name[local.env_name]
}

data "azurerm_resource_group" "rg" {
  name = local.rg_name
}

module "kv" {
  source = "../../modules/kv"

  kv_name                       = "insights360-${local.env_name}-kv"
  rg_name                       = local.rg_name
  sku_name                      = "standard"
  soft_delete_retention_days    = 7
  purge_protection_enabled      = true
  rbac_authorization_enabled    = true
  public_network_access_enabled = true
  location                      = data.azurerm_resource_group.rg.location

  tags = {
    env       = local.env_name
    managedBy = "terraform"
  }
}


module "kv_secrets" {
  source       = "../../modules/kv-sec-placeholder"
  key_vault_id = module.kv.id

  secret_names      = module.config.kv_secret_names[local.env_name]
  content_types     = module.config.kv_secret_content_types[local.env_name]
  placeholder_value = "PLACEHOLDER-${upper(local.env_name)}"

  tags = {
    env       = local.env_name
    managedBy = "terraform"
  }
  depends_on = [
    module.kv_rbac_admins,
    module.kv_rbac_readers
  ]
}

module "kv_rbac_readers" {
  source = "../../modules/rbac-assignments"

  scope = module.kv.id # KV resource ID

  assignments = [
    for pid in module.config.kv_secrets_readers_object_ids[local.env_name] : {
      principal_id         = pid
      role_definition_name = "Key Vault Secrets User"
      description          = "KV secrets read access (managed by Terraform)"
    }
  ]
  depends_on = [
    module.kv
  ]
}

module "kv_rbac_admins" {
  source = "../../modules/rbac-assignments"

  scope = module.kv.id # KV resource ID

  assignments = [
    for pid in module.config.kv_secrets_officer_object_ids[local.env_name] : {
      principal_id         = pid
      role_definition_name = "Key Vault Secrets Officer"
      description          = "KV secrets officer access (managed by Terraform)"
    }
  ]
  depends_on = [
    module.kv
  ]
}
