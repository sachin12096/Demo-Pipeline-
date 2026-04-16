
module "config" {
  source = "../../../modules/config"
}

locals {
  github_org  = module.config.github_org
  github_repo = module.config.github_repo
  env_name    = "dev"
}

#Existing Resource Group
data "azurerm_resource_group" "rg_dev_shared" {
  name = module.config.rg_name[local.env_name]
}

data "azurerm_storage_account" "dev_sa" {
  name                = module.config.sa_name[local.env_name]
  resource_group_name = data.azurerm_resource_group.rg_dev_shared.name
}

#Existing App Registration
data "azuread_application" "dev" {
  display_name = module.config.azuread_app_name[local.env_name]
}

#Existing Service Principal for that app
data "azuread_service_principal" "dev" {
  client_id = data.azuread_application.dev.client_id
}

# GitHub OIDC FICs for dev (push to main + pull_request)
resource "azuread_application_federated_identity_credential" "dev_push" {
  application_id = data.azuread_application.dev.id
  display_name   = "github-dev"
  description    = "GitHub Actions - dev branch"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:ref:refs/heads/dev"
}

resource "azuread_application_federated_identity_credential" "dev_push_env" {
  application_id = data.azuread_application.dev.id
  display_name   = "github-dev-env"
  description    = "GitHub Actions - dev branch if using environment"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:environment:dev"
}

resource "azuread_application_federated_identity_credential" "dev_pr" {
  application_id = data.azuread_application.dev.id
  display_name   = "github-pr"
  description    = "GitHub Actions - pull request"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:pull_request"
}

# Provide the dev SP, the Contributor role on dev RG
resource "azurerm_role_assignment" "dev_contributor" {
  scope                = data.azurerm_resource_group.rg_dev_shared.id
  role_definition_name = "Contributor"
  principal_id         = data.azuread_service_principal.dev.object_id
}

resource "azurerm_role_assignment" "dev_kv_access_admin" {
  scope                = data.azurerm_resource_group.rg_dev_shared.id
  role_definition_name = "Key Vault Data Access Administrator" #Note:  this has to be updated to User Access Administrator, othwise the SP can't assign RBAC apart from KV roles
  principal_id         = data.azuread_service_principal.dev.object_id
  depends_on           = [azurerm_role_assignment.dev_contributor]
}

resource "azurerm_role_assignment" "dev_sa_contributor" {
  scope                = data.azurerm_storage_account.dev_sa.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azuread_service_principal.dev.object_id
  depends_on           = [azurerm_role_assignment.dev_contributor]
}

resource "azurerm_role_assignment" "dev_kv_access_officer" {
  scope                = data.azurerm_resource_group.rg_dev_shared.id
  role_definition_name = "Key Vault Secrets Officer" #Note:  this has to be updated to User Access Administrator, othwise the SP can't assign RBAC apart from KV roles
  principal_id         = data.azuread_service_principal.dev.object_id
  depends_on           = [azurerm_role_assignment.dev_contributor]
}
