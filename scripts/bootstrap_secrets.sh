#!/usr/bin/env bash
set -euo pipefail
source .env
# databricks auth login --host "$DBX_URL"      # opens a browser once to sign you in
databricks secrets create-scope lakehouse 2>/dev/null || true
put() { databricks secrets put-secret lakehouse "$1" --string-value "$2"; }
put sp-client-id "$SP_ID"
put sp-client-secret "$SP_SECRET"
put tenant-id "$TENANT_ID"
put sql-jdbc-url "jdbc:sqlserver://$SQL_SERVER:1433;database=$SQL_DB;encrypt=true;trustServerCertificate=false;loginTimeout=30;"
put sql-user "$SQL_USER"
put sql-password "$SQL_PASSWORD"