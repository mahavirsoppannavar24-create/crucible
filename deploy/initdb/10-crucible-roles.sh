#!/bin/sh
# Run by the postgres image once, when it initialises an empty data
# directory: creates the crucible database and its owner and coordinator
# roles (see crucible-roles.psql).
set -e
: "${CRUCIBLE_DB_OWNER_PASSWORD:?CRUCIBLE_DB_OWNER_PASSWORD must be set}"
: "${CRUCIBLE_DB_APP_PASSWORD:?CRUCIBLE_DB_APP_PASSWORD must be set}"
psql --no-psqlrc -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v database=crucible \
  -v owner_role=crucible_owner -v "owner_password=$CRUCIBLE_DB_OWNER_PASSWORD" \
  -v app_role=crucible_app -v "app_password=$CRUCIBLE_DB_APP_PASSWORD" \
  -f /docker-entrypoint-initdb.d/crucible-roles.psql
