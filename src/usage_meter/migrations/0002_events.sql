-- 0002: raw events, partitioned by month on occurred_at, with row-level
-- security, plus the functions that create monthly partitions.
--
-- Runs as meter_owner. See docs/design.md sections 3 and 8.

CREATE TABLE events (
    tenant_id   bigint      NOT NULL,
    occurred_at timestamptz NOT NULL,
    event_id    text        NOT NULL CHECK (length(event_id) BETWEEN 1 AND 128),
    meter       text        NOT NULL CHECK (length(meter) BETWEEN 1 AND 64),
    value       numeric     NOT NULL CHECK (value >= 0),
    properties  jsonb,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    -- Postgres requires the partition key in every unique constraint. This
    -- order also serves "tenant X between t1 and t2" range scans.
    PRIMARY KEY (tenant_id, occurred_at, event_id)
) PARTITION BY RANGE (occurred_at);

-- Fail closed: if app.tenant_id was never set in the session,
-- current_setting() raises; after a transaction that set it locally it reads
-- as '' and the bigint cast raises. Either way no rows are visible or written.
ALTER TABLE events ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON events
    USING (tenant_id = current_setting('app.tenant_id')::bigint)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);

-- meter_app works through the parent only, where the policy applies. It gets
-- no privileges on partitions, so it cannot bypass the parent's policy.
REVOKE ALL ON TABLE events FROM PUBLIC;
GRANT INSERT, SELECT ON TABLE events TO meter_app;


-- Creates the partition for the month containing p_month (the day is
-- ignored). Returns true if it was created, false if it already existed.
--
-- Bounds are built in UTC with make_timestamptz, never from a date cast,
-- which would follow the session TimeZone. The catalog is checked first, so
-- a routine call for an existing month takes no lock on events. Only the
-- create path takes a transaction-level advisory lock, then checks again, so
-- concurrent callers cannot race to create the same partition.
CREATE FUNCTION ensure_events_partition(p_month date)
RETURNS boolean
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_year       int := extract(year FROM p_month)::int;
    v_month      int := extract(month FROM p_month)::int;
    v_next_year  int := CASE WHEN v_month = 12 THEN v_year + 1 ELSE v_year END;
    v_next_month int := CASE WHEN v_month = 12 THEN 1 ELSE v_month + 1 END;
    v_lower      timestamptz := make_timestamptz(v_year, v_month, 1, 0, 0, 0, 'UTC');
    v_upper      timestamptz := make_timestamptz(v_next_year, v_next_month, 1, 0, 0, 0, 'UTC');
    v_name       text := format('events_y%sm%s', v_year, lpad(v_month::text, 2, '0'));
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_inherits AS i
        JOIN pg_class AS c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'public.events'::regclass AND c.relname = v_name
    ) THEN
        RETURN false;
    END IF;

    PERFORM pg_advisory_xact_lock(hashtextextended('usage_meter.events_partitions', 0));

    -- Another session may have created it while we waited for the lock.
    IF EXISTS (
        SELECT 1
        FROM pg_inherits AS i
        JOIN pg_class AS c ON c.oid = i.inhrelid
        WHERE i.inhparent = 'public.events'::regclass AND c.relname = v_name
    ) THEN
        RETURN false;
    END IF;

    -- Bound literals are written in UTC so the catalog reads unambiguously.
    EXECUTE format(
        'CREATE TABLE public.%I PARTITION OF public.events FOR VALUES FROM (%L) TO (%L)',
        v_name,
        to_char(v_lower AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') || '+00',
        to_char(v_upper AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') || '+00'
    );
    RETURN true;
END
$$;

-- Ensures one partition per month from the month of p_from to the month of
-- p_to, inclusive. Returns how many partitions were created.
CREATE FUNCTION ensure_events_partitions(p_from date, p_to date)
RETURNS integer
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    v_month   date := make_date(extract(year FROM p_from)::int, extract(month FROM p_from)::int, 1);
    v_last    date := make_date(extract(year FROM p_to)::int, extract(month FROM p_to)::int, 1);
    v_created integer := 0;
BEGIN
    IF v_month > v_last THEN
        RAISE EXCEPTION 'p_from (%) is after p_to (%)', p_from, p_to;
    END IF;
    WHILE v_month <= v_last LOOP
        IF ensure_events_partition(v_month) THEN
            v_created := v_created + 1;
        END IF;
        -- date + interval is a timestamp without time zone: no TimeZone involved.
        v_month := (v_month + interval '1 month')::date;
    END LOOP;
    RETURN v_created;
END
$$;

-- Owner-only. (meter_app could not create tables anyway.)
REVOKE EXECUTE ON FUNCTION ensure_events_partition(date) FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION ensure_events_partitions(date, date) FROM PUBLIC;

-- Initial partitions for the default 35-day acceptance window through 3
-- months ahead, so they exist before the API serves its first request.
-- `usage-meter migrate` re-ensures this range on every run using the
-- configured ACCEPT_WINDOW_DAYS. (now() AT TIME ZONE 'UTC') is a UTC
-- timestamp without time zone, so the ::date casts do not depend on TimeZone.
SELECT ensure_events_partitions(
    ((now() AT TIME ZONE 'UTC') - interval '35 days')::date,
    ((now() AT TIME ZONE 'UTC') + interval '3 months')::date
);
