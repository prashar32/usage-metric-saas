-- Creates the two application roles and hands the database to meter_owner.
--
-- Runs once, as the postgres superuser, from docker-entrypoint-initdb.d.
-- The postgres image runs initdb scripts ONLY when the data volume is empty.
-- To re-run it locally: docker compose down -v (this deletes all data).
--
-- Outside docker, run this file once with psql as a superuser, connected to
-- the target database, with METER_OWNER_PASSWORD and METER_APP_PASSWORD set
-- in the environment (\getenv needs psql 15+).

\getenv owner_password METER_OWNER_PASSWORD
\getenv app_password METER_APP_PASSWORD

\if :{?owner_password}
\else
    DO $$ BEGIN RAISE EXCEPTION 'METER_OWNER_PASSWORD is not set'; END $$;
\endif
\if :{?app_password}
\else
    DO $$ BEGIN RAISE EXCEPTION 'METER_APP_PASSWORD is not set'; END $$;
\endif

-- Owns the schema. Used by migrations, the rollup worker, the seed and the CLI.
-- As table owner it is not subject to row-level security.
CREATE ROLE meter_owner LOGIN PASSWORD :'owner_password';

-- Used by the API only. Gets explicit grants per table in the migrations,
-- and is always subject to row-level security.
CREATE ROLE meter_app LOGIN PASSWORD :'app_password';
ALTER ROLE meter_app SET statement_timeout = '5s';

-- Make meter_owner the database owner. On Postgres 15+ the public schema is
-- owned by pg_database_owner, so meter_owner can create objects in it.
SELECT format('ALTER DATABASE %I OWNER TO meter_owner', current_database()) \gexec

-- Only our two roles may connect, and only they may use the public schema.
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database()) \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO meter_owner, meter_app', current_database()) \gexec
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO meter_app;
