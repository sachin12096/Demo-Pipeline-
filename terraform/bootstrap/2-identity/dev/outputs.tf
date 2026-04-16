output "dev_client_id" {
  value = data.azuread_application.dev.client_id
}

output "tenant_id" {
  value = var.tenant_id
}

output "rg_dev_name" {
  value = data.azurerm_resource_group.rg_dev_shared.name
}
