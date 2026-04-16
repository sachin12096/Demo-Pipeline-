output "secret_ids" {
  description = "Map of secret name -> secret ID"
  value       = { for k, v in azurerm_key_vault_secret.secrets : k => v.id }
}
