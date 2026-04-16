variable "kv_name" {
  type        = string
  description = "Key Vault name (3-24 chars, globally unique)."
}

variable "rg_name" {
  type        = string
  description = "Resource group where the Key Vault will live."
}

variable "sku_name" {
  type    = string
  default = "standard"
  validation {
    condition     = contains(["standard", "premium"], var.sku_name)
    error_message = "sku_name must be 'standard' or 'premium'."
  }
}

variable "soft_delete_retention_days" {
  type        = number
  description = "value for the number of days to retain deleted key vault (7-90 days)"
}

variable "purge_protection_enabled" {
  type        = bool
  default     = true
  description = "value to enable purge protection on key vault"
}

variable "enable_rbac_authorization" {
  type        = bool
  default     = true
  description = "value to enable rbac authorization on key vault"
}

variable "public_network_access_enabled" {
  type        = bool
  description = "value to enable public network access on key vault"
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "value for tags to be applied to the key vault"
}

variable "rbac_authorization_enabled" {
  type        = bool
  default     = true
  description = "value to enable rbac authorization on key vault"
}

variable "location" {
  type        = string
  description = "Azure region where the Key Vault will be created."
}
