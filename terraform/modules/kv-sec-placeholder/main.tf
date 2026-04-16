resource "azurerm_key_vault_secret" "secrets" {
  for_each = toset(var.secret_names)

  name         = each.value
  value        = var.placeholder_value
  key_vault_id = var.key_vault_id

  # Use provided content_type per secret if present, else 'placeholder'
  content_type = try(var.content_types[each.value], "placeholder")

  tags = merge(
    { managedBy = "terraform" },
    var.tags
  )

  lifecycle {
    ignore_changes  = [value] # allows manual rotations/updates outside TF
    prevent_destroy = true    # protects secrets from accidental destroy
  }
}
