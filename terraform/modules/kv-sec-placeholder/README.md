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
| [azurerm_key_vault_secret.secrets](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/key_vault_secret) | resource |

## Inputs

| Name | Description | Type | Default | Required |
|------|-------------|------|---------|:--------:|
| <a name="input_content_types"></a> [content\_types](#input\_content\_types) | Optional map of secret-name -> content\_type | `map(string)` | `{}` | no |
| <a name="input_key_vault_id"></a> [key\_vault\_id](#input\_key\_vault\_id) | ID of the Key Vault to put secrets in | `string` | n/a | yes |
| <a name="input_placeholder_value"></a> [placeholder\_value](#input\_placeholder\_value) | Value to seed each secret with; will be ignored by Terraform afterwards | `string` | `"PLACEHOLDER"` | no |
| <a name="input_secret_names"></a> [secret\_names](#input\_secret\_names) | List of secret names to create with placeholder values | `list(string)` | n/a | yes |
| <a name="input_tags"></a> [tags](#input\_tags) | Optional tags to apply to secrets | `map(string)` | `{}` | no |

## Outputs

| Name | Description |
|------|-------------|
| <a name="output_secret_ids"></a> [secret\_ids](#output\_secret\_ids) | Map of secret name -> secret ID |
