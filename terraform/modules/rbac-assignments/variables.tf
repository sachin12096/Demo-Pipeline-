variable "scope" {
  description = "Default scope for role assignments (resource ID of KV/RG/subscription)."
  type        = string
  default     = ""
}

variable "assignments" {
  description = <<EOT
List of role assignments. Provide exactly ONE of role_definition_name or role_definition_id.
Optionally override scope per assignment.
EOT
  type = list(object({
    principal_id = string

    role_definition_name = optional(string) # e.g., "Key Vault Secrets User"
    role_definition_id   = optional(string) # GUID or full role definition ID

    scope                                  = optional(string)
    description                            = optional(string)
    condition                              = optional(string)
    condition_version                      = optional(string)
    delegated_managed_identity_resource_id = optional(string)
    skip_service_principal_aad_check       = optional(bool)
  }))

  # Exactly one of name/id, treating null/whitespace as empty
  validation {
    condition = alltrue([
      for a in var.assignments :
      (
        (length(trimspace((try(a.role_definition_name, null) == null) ? "" : a.role_definition_name)) > 0)
        !=
        (length(trimspace((try(a.role_definition_id, null) == null) ? "" : a.role_definition_id)) > 0)
      )
    ])
    error_message = "Each assignment must set exactly one of role_definition_name or role_definition_id (non-empty)."
  }
}
