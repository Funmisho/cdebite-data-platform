#!/usr/bin/env bash
set -euo pipefail

LOCATION=switzerlandnorth
RG=rg-cdebite-tfstate
SA=stcdebitetf$RANDOM$RANDOM
echo "Storage Account Name: $SA"     # write this name down, you'll need it in the backend config

az group create --name "$RG" --location "$LOCATION"

az storage account create --name "$SA" --resource-group "$RG" --location "$LOCATION" \
  --sku Standard_LRS --kind StorageV2 \
  --min-tls-version TLS1_2 --allow-blob-public-access false

az storage account blob-service-properties update \
  --account-name "$SA" --resource-group "$RG" --enable-versioning true

az storage container create --name tfstate --account-name "$SA" --auth-mode key
