-- 0003: the delta queue (rollup_pending) and the hourly rollup (usage_hourly).
--
-- Runs as meter_owner. See docs/design.md sections 3, 5 and 6.

-- Append-only from the API's side: one row per (tenant, meter, hour) per
-- ingested batch, holding the aggregates of the rows that batch inserted.
-- No unique key, so concurrent ingests never contend on it. The worker
-- deletes rows as it folds them into usage_hourly.
CREATE TABLE rollup_pending (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id   bigint      NOT NULL,
    meter       text        NOT NULL,
    bucket      timestamptz NOT NULL,   -- start of the UTC hour
    value_sum   numeric     NOT NULL,
    event_count bigint      NOT NULL,
    value_min   numeric     NOT NULL,
    value_max   numeric     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX rollup_pending_tenant_meter_bucket_idx
    ON rollup_pending (tenant_id, meter, bucket);

-- High insert/delete churn: vacuum by row count, not by table fraction.
ALTER TABLE rollup_pending SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold    = 5000,
    autovacuum_vacuum_cost_delay   = 0
);

-- Written only by the worker (and the seed), both as meter_owner.
CREATE TABLE usage_hourly (
    tenant_id   bigint      NOT NULL,
    meter       text        NOT NULL,
    bucket      timestamptz NOT NULL,   -- start of the UTC hour
    value_sum   numeric     NOT NULL,
    event_count bigint      NOT NULL,
    value_min   numeric     NOT NULL,
    value_max   numeric     NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, meter, bucket)
);

-- Same fail-closed policy as events (see 0002).
ALTER TABLE rollup_pending ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON rollup_pending
    USING (tenant_id = current_setting('app.tenant_id')::bigint)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);

ALTER TABLE usage_hourly ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON usage_hourly
    USING (tenant_id = current_setting('app.tenant_id')::bigint)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);

-- meter_app appends deltas and reads both tables for the usage query. It
-- never deletes or updates. (Identity columns need no sequence grant.)
REVOKE ALL ON TABLE rollup_pending, usage_hourly FROM PUBLIC;
GRANT INSERT, SELECT ON TABLE rollup_pending TO meter_app;
GRANT SELECT ON TABLE usage_hourly TO meter_app;
