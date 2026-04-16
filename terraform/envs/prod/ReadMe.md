## Requirements

| Name | Version |
|------|---------|
| <a name="requirement_terraform"></a> [terraform](#requirement\_terraform) | >= 1.6.0 |
| <a name="requirement_azurerm"></a> [azurerm](#requirement\_azurerm) | ~> 4.0 |

## Providers

| Name | Version |
|------|---------|
| <a name="provider_azurerm"></a> [azurerm](#provider\_azurerm) | 4.44.0 |

## Modules

| Name | Source | Version |
|------|--------|---------|
| <a name="module_config"></a> [config](#module\_config) | ../../modules/config | n/a |
| <a name="module_kv"></a> [kv](#module\_kv) | ../../modules/kv | n/a |
| <a name="module_kv_rbac_admins"></a> [kv\_rbac\_admins](#module\_kv\_rbac\_admins) | ../../modules/rbac-assignments | n/a |
| <a name="module_kv_rbac_readers"></a> [kv\_rbac\_readers](#module\_kv\_rbac\_readers) | ../../modules/rbac-assignments | n/a |
| <a name="module_kv_secrets"></a> [kv\_secrets](#module\_kv\_secrets) | ../../modules/kv-sec-placeholder | n/a |

## Resources

| Name | Type |
|------|------|
| [azurerm_resource_group.rg](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs/data-sources/resource_group) | data source |

## Inputs

| Name | Description | Type | Default | Required |
|------|-------------|------|---------|:--------:|
| <a name="input_subscription_id"></a> [subscription\_id](#input\_subscription\_id) | The Azure subscription ID where resources will be created. | `string` | `"ba05e776-0fa7-4531-945d-4b5813d1a37d"` | no |
| <a name="input_tenant_id"></a> [tenant\_id](#input\_tenant\_id) | The Azure tenant ID where resources will be created. | `string` | `"555c5f0e-96a4-4ff9-a638-069d8fc44f48"` | no |

## Outputs

No outputs.


###############################

## Setup Steps


## Prerequisites:

### 1. Terraform Backend Resources

Bootstrap Terraform and create backend resources:

```bash
terraform/bootstrap/1-scripts/prod/bootstrap.sh
```

### 2.1: Initialize Identity Module

Navigate to the identity directory and initialize Terraform:

```bash
cd terraform/bootstrap/2-identity/prod
terraform init -backend-config=prod.state.tfbackend
```

### 2.2: Configure Permissions and Plan

1. Assign the "Storage Blob Data Contributor" role for the `tfstateprodeus2sa` storage account to the identity running Terraform
2. Run Terraform plan:

```bash
cd terraform/bootstrap/2-identity/prod
terraform plan
```

### 2.3: Apply Identity Configuration

Apply the Terraform configuration:

```bash
terraform apply
```

## Steps

### Step 1: Initialize prodelopment Environment

Navigate to the prodelopment environment and initialize:

```bash
cd terraform/envs/prod/
terraform init -backend-config=prod.state.tfbackend
```

### Step 2: Plan prodelopment Environment

Review the planned changes:

```bash
terraform plan
```

### Step 3: Apply prodelopment Environment

Deploy the prodelopment environment:

```bash
terraform apply
```
