#!/bin/sh
set -eu

: "${DATAFLOW_DB_PASSWORD:?DATAFLOW_DB_PASSWORD is required}"
: "${AIRFLOW_DB_PASSWORD:?AIRFLOW_DB_PASSWORD is required}"

psql --set=ON_ERROR_STOP=1 --dbname=postgres <<'SQL'
\getenv app_password DATAFLOW_DB_PASSWORD
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv admin_password POSTGRES_ADMIN_PASSWORD
SELECT format('CREATE ROLE dataflow_app LOGIN PASSWORD %L', :'app_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dataflow_app')\gexec
SELECT format('CREATE ROLE dataflow_airflow LOGIN PASSWORD %L', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dataflow_airflow')\gexec
ALTER ROLE dataflow_app WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'app_password';
ALTER ROLE dataflow_airflow WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'airflow_password';
ALTER ROLE dataflow WITH PASSWORD :'admin_password';
SELECT 'CREATE DATABASE dataflow OWNER dataflow_app'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'dataflow')\gexec
SELECT 'CREATE DATABASE airflow OWNER dataflow_airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
ALTER DATABASE dataflow OWNER TO dataflow_app;
ALTER DATABASE airflow OWNER TO dataflow_airflow;
REVOKE ALL ON DATABASE dataflow FROM PUBLIC;
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
GRANT CONNECT ON DATABASE dataflow TO dataflow_app;
GRANT CONNECT ON DATABASE airflow TO dataflow_airflow;
SQL

psql --set=ON_ERROR_STOP=1 --dbname=dataflow <<'SQL'
SELECT format('ALTER TABLE %I.%I OWNER TO dataflow_app', namespace.nspname, relation.relname)
FROM pg_class AS relation
JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
WHERE namespace.nspname = 'public'
  AND relation.relowner = 'dataflow'::regrole
  AND relation.relkind IN ('r', 'p', 'v', 'm', 'f')\gexec
SELECT format('ALTER SEQUENCE %I.%I OWNER TO dataflow_app', namespace.nspname, relation.relname)
FROM pg_class AS relation
JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
WHERE namespace.nspname = 'public'
  AND relation.relowner = 'dataflow'::regrole
  AND relation.relkind = 'S'\gexec
ALTER SCHEMA public OWNER TO dataflow_app;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO dataflow_app;
SQL

psql --set=ON_ERROR_STOP=1 --dbname=airflow <<'SQL'
SELECT format('ALTER TABLE %I.%I OWNER TO dataflow_airflow', namespace.nspname, relation.relname)
FROM pg_class AS relation
JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
WHERE namespace.nspname = 'public'
  AND relation.relowner = 'dataflow'::regrole
  AND relation.relkind IN ('r', 'p', 'v', 'm', 'f')\gexec
SELECT format('ALTER SEQUENCE %I.%I OWNER TO dataflow_airflow', namespace.nspname, relation.relname)
FROM pg_class AS relation
JOIN pg_namespace AS namespace ON namespace.oid = relation.relnamespace
WHERE namespace.nspname = 'public'
  AND relation.relowner = 'dataflow'::regrole
  AND relation.relkind = 'S'\gexec
ALTER SCHEMA public OWNER TO dataflow_airflow;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO dataflow_airflow;
SQL

echo "Database roles are ready (API and Airflow use separate non-superuser accounts)."
