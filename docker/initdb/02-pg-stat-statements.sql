-- Query statistics for benchmarks and debugging. Needs a superuser, so it
-- lives here (first start only); migration 0004 covers existing volumes by
-- checking for it and printing the one command to run if it is missing.
-- The library itself is loaded by shared_preload_libraries in docker-compose.yml.
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
