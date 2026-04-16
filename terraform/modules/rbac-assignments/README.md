## Requirements

No requirements.

## Providers

| Name | Version |
|------|---------|
| <a name="provider_azurerm"></a> [azurerm](#provider\_azurerm) | n/a |

## Modules

No modules.

## Resources

| Name | Type |
|------|------|
| [azurerm_role_assignment.this](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/role_assignment) | resource |

## Inputs

| Name | Description | Type | Default | Required |
|------|-------------|------|---------|:--------:|
| <a name="input_assignments"></a> [assignments](#input\_assignments) | List of role assignments. Provide exactly ONE of role\_definition\_name or role\_definition\_id.<br/>Optionally override scope per assignment. | <pre>list(object({<br/>    principal_id = string<br/><br/>    role_definition_name = optional(string) # e.g., "Key Vault Secrets User"<br/>    role_definition_id   = optional(string) # GUID or full role definition ID<br/><br/>    scope                                  = optional(string)<br/>    description                            = optional(string)<br/>    condition                              = optional(string)<br/>    condition_version                      = optional(string)<br/>    delegated_managed_identity_resource_id = optional(string)<br/>    skip_service_principal_aad_check       = optional(bool)<br/>  }))</pre> | n/a | yes |
| <a name="input_scope"></a> [scope](#input\_scope) | Default scope for role assignments (resource ID of KV/RG/subscription). | `string` | `""` | no |

## Outputs

| Name | Description |
|------|-------------|
| <a name="output_assignment_ids"></a> [assignment\_ids](#output\_assignment\_ids) | n/a |
