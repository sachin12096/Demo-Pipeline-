output "prod_client_id" {
  value = data.azuread_application.prod.client_id
}

output "tenant_id" {
  value = var.tenant_id
}

output "rg_prod_name" {
  value = data.azurerm_resource_group.rg_prod_shared.name
}
