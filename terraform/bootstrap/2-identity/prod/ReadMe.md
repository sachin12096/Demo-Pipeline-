## Requirements

| Name | Version |
|------|---------|
| <a name="requirement_terraform"></a> [terraform](#requirement\_terraform) | >= 1.6.0 |
| <a name="requirement_azuread"></a> [azuread](#requirement\_azuread) | ~> 3.0 |
| <a name="requirement_azurerm"></a> [azurerm](#requirement\_azurerm) | ~> 4.0 |
| <a name="requirement_random"></a> [random](#requirement\_random) | ~> 3.6 |

## Providers

| Name | Version |
|------|---------|
| <a name="provider_azuread"></a> [azuread](#provider\_azuread) | 3.5.0 |
| <a name="provider_azurerm"></a> [azurerm](#provider\_azurerm) | 4.44.0 |

## Modules

| Name | Source | Version |
|------|--------|---------|
| <a name="module_config"></a> [config](#module\_config) | ../../../modules/config | n/a |

## Resources

| Name | Type |
|------|------|
| [azuread_application_federated_identity_credential.prod_pr](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs/resources/application_federated_identity_credential) | resource |
| [azuread_application_federated_identity_credential.prod_push](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs/resources/application_federated_identity_credential) | resource |
| [azuread_application_federated_identity_credential.prod_push_env](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs/resources/application_federated_identity_credential) | resource |
| [azurerm_role_assignment.prod_contributor](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/role_assignment) | resource |
| [azurerm_role_assignment.prod_sa_contributor](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/resources/role_assignment) | resource |
| [azuread_application.prod](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs/data-sources/application) | data source |
| [azuread_service_principal.prod](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs/data-sources/service_principal) | data source |
| [azurerm_resource_group.rg_prod_shared](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/data-sources/resource_group) | data source |
| [azurerm_storage_account.prod_sa](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/data-sources/storage_account) | data source |
| [azurerm_subscription.current](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/data-sources/subscription) | data source |

## Inputs

| Name | Description | Type | Default | Required |
|------|-------------|------|---------|:--------:|
| <a name="input_location"></a> [location](#input\_location) | The Azure region where resources will be created. | `string` | `"eastus2"` | no |
| <a name="input_subscription_id"></a> [subscription\_id](#input\_subscription\_id) | The Azure subscription ID where resources will be created. | `string` | `"ba05e776-0fa7-4531-945d-4b5813d1a37d"` | no |
| <a name="input_tenant_id"></a> [tenant\_id](#input\_tenant\_id) | The Azure tenant ID where resources will be created. | `string` | `"555c5f0e-96a4-4ff9-a638-069d8fc44f48"` | no |

## Outputs

| Name | Description |
|------|-------------|
| <a name="output_prod_client_id"></a> [prod\_client\_id](#output\_prod\_client\_id) | n/a |
| <a name="output_rg_prod_name"></a> [rg\_prod\_name](#output\_rg\_prod\_name) | n/a |
| <a name="output_tenant_id"></a> [tenant\_id](#output\_tenant\_id) | n/a |


###########################

# Terraform Bootstrap Identity Setup

## Step 1: Bootstrap Terraform Backend Resources

Bootstrap terraform and create backend resources:

```bash
cd terraform/bootstrap/1-scripts/prod
```

## Step 2: Assign Storage Permissions

### 2.1
Use the following Azure CLI command to assign the "Storage Blob Data Contributor" role for the `tfstateprodeus2sa` storage account to the identity running Terraform:

```bash
# Following is to assign the role for sumit.kumar@dataandinsights.net
az role assignment create \
  --assignee deb416f8-f344-4292-b7bc-c7a255cb243d \
  --role "Storage Blob Data Contributor" \
  --scope "/subscriptions/ba05e776-0fa7-4531-945d-4b5813d1a37d/resourceGroups/insight360-prod-eus2-shared-rg/providers/Microsoft.Storage/storageAccounts/tfstateprodeus2sa"
```
**Note:** Replace the `assignee` value with the appropriate object ID for your identity.

### 2.2
This `assignee` should have write permission to entra-id app registration as well to be able to create federated credentials.

## Step 3: Initialize Terraform

Navigate to the identity directory and initialize Terraform:

```bash
cd terraform/bootstrap/2-identity/prod
terraform init -backend-config=prod.state.tfbackend
```

## Step 4: Plan and Apply

Review the planned changes:

```bash
terraform plan
```

Apply the configuration:

```bash
terraform apply
```
