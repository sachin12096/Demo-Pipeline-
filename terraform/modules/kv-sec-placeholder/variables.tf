
variable "key_vault_id" {
  description = "ID of the Key Vault to put secrets in"
  type        = string
}

variable "secret_names" {
  description = "List of secret names to create with placeholder values"
  type        = list(string)
}

variable "placeholder_value" {
  description = "Value to seed each secret with; will be ignored by Terraform afterwards"
  type        = string
  default     = "PLACEHOLDER"
}

variable "content_types" {
  description = "Optional map of secret-name -> content_type"
  type        = map(string)
  default     = {}
}

variable "tags" {
  description = "Optional tags to apply to secrets"
  type        = map(string)
  default     = {}
}
