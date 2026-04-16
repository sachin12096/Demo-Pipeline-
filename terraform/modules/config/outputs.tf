output "github_org" {
  value = local.github_org
}

output "github_repo" {
  value = local.github_repo
}

output "rg_name" {
  value = local.rg_name # map: { dev = "...", prod = "..." }
}

output "sa_name" {
  value = local.sa_name # map: { dev = "...", prod = "..." }
}

output "azuread_app_name" {
  value = local.azuread_app_name # map: { dev = "...", prod = "..." }
}

output "kv_secret_names" {
  value = local.kv_secret_names
}

output "kv_secret_content_types" {
  value = local.kv_secret_content_types
}

output "kv_secrets_readers_object_ids" {
  value = local.kv_secrets_readers_object_ids
}

output "kv_secrets_officer_object_ids" {
  value = local.kv_secrets_officer_object_ids
}
