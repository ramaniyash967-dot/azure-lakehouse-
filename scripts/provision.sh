#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1


LOCATION=canadacentral
SUFFIX=$(openssl rand -hex 3)
RG=rg-lakehouse-$SUFFIX
LAKE=stlake$SUFFIX
SQL_SERVER=sql-lakehouse-$SUFFIX
SQL_DB=lakehouse
SQL_USER=lhadmin
SQL_PASSWORD="$(openssl rand -hex 12)Aa1"
KV=kv-lakehouse-$SUFFIX
ADF=adf-lakehouse-$SUFFIX
DBX=dbw-lakehouse-$SUFFIX
MY_IP=$(curl -s https://api.ipify.org)

az group create -n "$RG" -l "$LOCATION" --tags project=azure-lakehouse -o none

# 1. Data lake: the hierarchical namespace turns a storage account into ADLS Gen2
az storage account create -n "$LAKE" -g "$RG" -l "$LOCATION" --sku Standard_LRS --kind StorageV2 --hns true --min-tls-version TLS1_2 -o none
for c in landing bronze silver gold quarantine; do
  az storage fs create -n "$c" --account-name "$LAKE" --auth-mode key -o none
done
LAKE_ID=$(az storage account show -n "$LAKE" -g "$RG" --query id -o tsv)

# 2. Azure SQL Database (serverless, pauses itself): the source system and the serving layer
az sql server create -n "$SQL_SERVER" -g "$RG" -l "$LOCATION" --admin-user "$SQL_USER" --admin-password "$SQL_PASSWORD" -o none
az sql server firewall-rule create -g "$RG" -s "$SQL_SERVER" -n allow-azure-services --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0 -o none
az sql server firewall-rule create -g "$RG" -s "$SQL_SERVER" -n my-ip --start-ip-address "$MY_IP" --end-ip-address "$MY_IP" -o none
az sql db create -g "$RG" -s "$SQL_SERVER" -n "$SQL_DB" --edition GeneralPurpose --family Gen5 --capacity 1 --compute-model Serverless --auto-pause-delay 60 --min-capacity 0.5 --max-size 2GB -o none

# 3. Key Vault, with RBAC so your own login can write secrets
az keyvault create -n "$KV" -g "$RG" -l "$LOCATION" --enable-rbac-authorization true -o none
KV_ID=$(az keyvault show -n "$KV" -g "$RG" --query id -o tsv)
ME=$(az ad signed-in-user show --query id -o tsv)
az role assignment create --assignee-object-id "$ME" --assignee-principal-type User --role "Key Vault Secrets Officer" --scope "$KV_ID" -o none

# 4. Service principal that Databricks uses to read and write the lake
read -r SP_ID SP_SECRET TENANT < <(az ad sp create-for-rbac --name "sp-lakehouse-$SUFFIX" --role "Storage Blob Data Contributor" --scopes "$LAKE_ID" --query '[appId,password,tenant]' -o tsv | tr -d '\r' | tr '\t\n' '  '; echo)
[ -n "${SP_SECRET:-}" ] || { echo "Service principal secret is empty, stopping"; exit 1; }

# 5. Data Factory, whose managed identity can write to the lake and read Key Vault secrets
az datafactory create -g "$RG" -n "$ADF" -l "$LOCATION" -o none
ADF_MI=$(az datafactory show -g "$RG" -n "$ADF" --query identity.principalId -o tsv)
az role assignment create --assignee-object-id "$ADF_MI" --assignee-principal-type ServicePrincipal --role "Storage Blob Data Contributor" --scope "$LAKE_ID" -o none
az role assignment create --assignee-object-id "$ADF_MI" --assignee-principal-type ServicePrincipal --role "Key Vault Secrets User" --scope "$KV_ID" -o none

# 6. Databricks workspace (Premium tier; change to --sku standard if the free trial rejects premium)
az databricks workspace create -g "$RG" -n "$DBX" -l "$LOCATION" --sku premium -o none
DBX_HOST=$(az databricks workspace show -g "$RG" -n "$DBX" --query workspaceUrl -o tsv)

# 7. Secrets into Key Vault (the role assignment above needs a minute to take effect)
echo "Waiting 60 seconds for the Key Vault role to take effect..."
sleep 60
az keyvault secret set --vault-name "$KV" -n sql-admin-password --value="$SQL_PASSWORD" -o none
az keyvault secret set --vault-name "$KV" -n sp-client-secret --value="$SP_SECRET" -o none

cat > .env <<EOF
export RG=$RG
export LAKE_ACCOUNT=$LAKE
export ADF=$ADF
export KV=$KV
export DBX_URL=https://$DBX_HOST
export SQL_SERVER=$SQL_SERVER.database.windows.net
export SQL_DB=$SQL_DB
export SQL_USER=$SQL_USER
export SQL_PASSWORD=$SQL_PASSWORD
export SQL_URL="mssql+pyodbc://$SQL_USER:$SQL_PASSWORD@$SQL_SERVER.database.windows.net:1433/$SQL_DB?driver=ODBC+Driver+18+for+SQL+Server"
export SP_ID=$SP_ID
export SP_SECRET=$SP_SECRET
export TENANT_ID=$TENANT
EOF

echo "Done. Everything is in resource group $RG and the settings are in .env"