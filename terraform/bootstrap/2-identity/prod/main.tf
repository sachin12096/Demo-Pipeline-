
module "config" {
  source = "../../../modules/config"
}

locals {
  github_org  = module.config.github_org
  github_repo = module.config.github_repo
  env_name    = "prod"
}

#Existing Resource Group
data "azurerm_resource_group" "rg_prod_shared" {
  name = module.config.rg_name[local.env_name]
}

data "azurerm_storage_account" "prod_sa" {
  name                = module.config.sa_name[local.env_name]
  resource_group_name = data.azurerm_resource_group.rg_prod_shared.name
}

#Existing App Registration
data "azuread_application" "prod" {
  display_name = module.config.azuread_app_name[local.env_name]
}

#Existing Service Principal for that app
data "azuread_service_principal" "prod" {
  client_id = data.azuread_application.prod.client_id
}

# GitHub OIDC FICs for prod (push to main + pull_request)
resource "azuread_application_federated_identity_credential" "prod_push" {
  application_id = data.azuread_application.prod.id
  display_name   = "github-prod"
  description    = "GitHub Actions - main branch"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:ref:refs/heads/main"
}
resource "azuread_application_federated_identity_credential" "prod_push_env" {
  application_id = data.azuread_application.prod.id
  display_name   = "github-prod-env"
  description    = "GitHub Actions - main branch if using environment"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:environment:prod"
}

resource "azuread_application_federated_identity_credential" "prod_pr" {
  application_id = data.azuread_application.prod.id
  display_name   = "github-pr"
  description    = "GitHub Actions - pull request"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${local.github_org}/${local.github_repo}:pull_request"
}

# Provide the prod SP, the Contributor role on prod RG
resource "azurerm_role_assignment" "prod_contributor" {
  scope                = data.azurerm_resource_group.rg_prod_shared.id
  role_definition_name = "Contributor"
  principal_id         = data.azuread_service_principal.prod.object_id
}

resource "azurerm_role_assignment" "prod_kv_access_admin" {
  scope                = data.azurerm_resource_group.rg_prod_shared.id
  role_definition_name = "Key Vault Data Access Administrator" #Note:  this has to be updated to User Access Administrator, othwise the SP can't assign RBAC apart from KV roles
  principal_id         = data.azuread_service_principal.prod.object_id
  depends_on           = [azurerm_role_assignment.prod_contributor]
}

resource "azurerm_role_assignment" "prod_sa_contributor" {
  scope                = data.azurerm_storage_account.prod_sa.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azuread_service_principal.prod.object_id
  depends_on           = [azurerm_role_assignment.prod_contributor]
}

resource "azurerm_role_assignment" "prod_kv_access_officer" {
  scope                = data.azurerm_resource_group.rg_prod_shared.id
  role_definition_name = "Key Vault Secrets Officer" #Note:  this has to be updated to User Access Administrator, othwise the SP can't assign RBAC apart from KV roles
  principal_id         = data.azuread_service_principal.prod.object_id
  depends_on           = [azurerm_role_assignment.prod_contributor]
}
