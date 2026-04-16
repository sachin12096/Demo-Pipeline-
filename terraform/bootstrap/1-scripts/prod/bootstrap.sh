# Run the following incase of this error:
  #(SubscriptionNotFound) Subscription ******** was not found.
  #Code: SubscriptionNotFound
  #Message: Subscription *********** was not found.
# az provider register --namespace Microsoft.Storage

#!/bin/bash
SUB="ba05e776-0fa7-4531-945d-4b5813d1a37d"
LOC="eastus2"
RG_BK="insight360-prod-eus2-shared-rg"
SA_BK="tfstateprodeus2sa"
CN_BK_ID="tfstate-identity"   # Container name to store state for the identity tf
CN_BK_ENV="tfstate-prod"      # Container name to store state for the prod environment tf

az account set --subscription "$SUB"

#RG (idempotent)
if ! az group show -n "$RG_BK" &>/dev/null; then
  az group create -n "$RG_BK" -l "$LOC"
fi

# Storage account (idempotent)
if ! az storage account show -g "$RG_BK" -n "$SA_BK" &>/dev/null; then
  az storage account create -n "$SA_BK" -g "$RG_BK" -l "$LOC" \
    --sku Standard_LRS --kind StorageV2 --min-tls-version TLS1_2 \
    --allow-blob-public-access false
fi

# Get a key for data-plane ops
ACCOUNT_KEY="$(az storage account keys list -g "$RG_BK" -n "$SA_BK" --query "[0].value" -o tsv)"

# Create container for TF-identity (idempotent)
az storage container create \
  --name "$CN_BK_ID" \
  --account-name "$SA_BK" \
  --account-key "$ACCOUNT_KEY" \
  --auth-mode key 1>/dev/null

# Create container for TF-dev (idempotent)
az storage container create \
  --name "$CN_BK_ENV" \
  --account-name "$SA_BK" \
  --account-key "$ACCOUNT_KEY" \
  --auth-mode key 1>/dev/null

# Optional: enable protections (blob + container soft delete, versioning)
az storage account blob-service-properties update \
  --account-name "$SA_BK" \
  --resource-group "$RG_BK" \
  --enable-delete-retention true --delete-retention-days 7 \
  --enable-versioning true 1>/dev/null
