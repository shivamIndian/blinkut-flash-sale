#!/bin/sh
# Bootstrap isolated logical PostgreSQL databases and least-privilege roles.
# Passwords are read exclusively from environment variables (never hardcoded).
set -eu

: "${INVENTORY_DB_PASSWORD:?INVENTORY_DB_PASSWORD is required}"
: "${CATALOG_DB_PASSWORD:?CATALOG_DB_PASSWORD is required}"
: "${CHECKOUT_DB_PASSWORD:?CHECKOUT_DB_PASSWORD is required}"
: "${PAYMENT_DB_PASSWORD:?PAYMENT_DB_PASSWORD is required}"
: "${NOTIFICATION_DB_PASSWORD:?NOTIFICATION_DB_PASSWORD is required}"

create_service_db() {
  db_name="$1"
  role_name="$2"
  role_pass="$3"

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v db_name="$db_name" \
    -v role_name="$role_name" \
    -v role_pass="$role_pass" <<'EOSQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE', :'role_name', :'role_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'role_name')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'db_name', :'role_name')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'db_name')
\gexec

SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', :'db_name')
\gexec

SELECT format('GRANT CONNECT, TEMP ON DATABASE %I TO %I', :'db_name', :'role_name')
\gexec
EOSQL

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db_name" \
    -v role_name="$role_name" <<'EOSQL'
CREATE EXTENSION IF NOT EXISTS pgcrypto;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SELECT format('GRANT USAGE, CREATE ON SCHEMA public TO %I', :'role_name')
\gexec
EOSQL
}

create_service_db "inventory_db"    "inventory_user"    "$INVENTORY_DB_PASSWORD"
create_service_db "catalog_db"      "catalog_user"      "$CATALOG_DB_PASSWORD"
create_service_db "checkout_db"     "checkout_user"     "$CHECKOUT_DB_PASSWORD"
create_service_db "payment_db"      "payment_user"      "$PAYMENT_DB_PASSWORD"
create_service_db "notification_db" "notification_user" "$NOTIFICATION_DB_PASSWORD"
