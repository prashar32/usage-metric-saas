-- 0004: pg_stat_statements, for seeing where database time goes.
--
-- CREATE EXTENSION pg_stat_statements needs a superuser, and migrations run as
-- meter_owner. Fresh docker volumes get it from docker/initdb. Elsewhere this
-- creates it when the migrating role is allowed to, and otherwise warns with
-- the command to run. It is monitoring only, so it never fails the migration.
-- The library must also be in shared_preload_libraries (docker-compose.yml)
-- before its views return data.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements') THEN
        BEGIN
            CREATE EXTENSION pg_stat_statements;
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE WARNING 'pg_stat_statements is not installed. As a superuser, run: CREATE EXTENSION pg_stat_statements;';
        END;
    END IF;
END
$$;
