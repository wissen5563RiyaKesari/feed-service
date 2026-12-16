#!/bin/bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v app_user="$DB_APP_USER" -v app_password="$DB_APP_PASSWORD" \
    -v dual_user="$DB_DUAL_USER" -v dual_password="$DB_DUAL_PASSWORD" <<'SQL'
CREATE ROLE :"app_user" LOGIN PASSWORD :'app_password';
CREATE ROLE :"dual_user" LOGIN PASSWORD :'dual_password';
CREATE SCHEMA :"app_user" AUTHORIZATION :"app_user";
CREATE SCHEMA :"dual_user" AUTHORIZATION :"dual_user";
ALTER ROLE :"app_user" SET search_path TO :"app_user";
ALTER ROLE :"dual_user" SET search_path TO :"dual_user";
SQL
