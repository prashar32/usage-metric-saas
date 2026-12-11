# usage-meter design

Status: describes the implemented system (see section 16 for how it was
built, commit by commit). When code and doc disagree, fix one of them in the
same commit. Measured numbers live in docs/benchmarks.md.

## 1. Goals and non-goals

Goals

- Tenants send usage events in batches. Each event names a meter (for example
  `api_calls` or `storage_gb_hours`), a time and a value.
- Each tenant can query only its own usage: sum, count, min and max per meter,
  by hour, day, month or in total, over a UTC time range.
- Writes are idempotent. A retried batch never double-counts.
- Usage reads are exact and current. No staleness window.
- It handles 50M+ events with heavy concurrent reads and writes on one
  Postgres instance.
- `docker compose up` starts everything locally.

Non-goals for v1 (see section 13, "Future work")

- Billing days in local time zones. All buckets are UTC.
- Distinct counts (unique users and similar).
- Group-by on event properties.
- An HTTP admin API. Tenants and keys are managed with a CLI.

## 2. Architecture

```
client --POST /v1/events--> api (role meter_app, RLS)
                             one statement:
                               INSERT INTO events ... ON CONFLICT DO NOTHING RETURNING
                               -> INSERT INTO rollup_pending (per-hour deltas)

worker (role meter_owner) -- one statement, loops:
                               DELETE a batch from rollup_pending RETURNING
                               -> INSERT INTO usage_hourly ON CONFLICT DO UPDATE (add)

client --GET /v1/usage----> api (role meter_app, RLS)
                             one statement:
                               usage_hourly UNION ALL rollup_pending -> aggregate
```

Docker compose services:

| Service   | Role          | Purpose                                              |
|-----------|---------------|------------------------------------------------------|
| `db`      | -             | PostgreSQL. An init script creates the two roles.    |
| `migrate` | `meter_owner` | One-shot. Applies migrations, then exits.            |
| `api`     | `meter_app`   | FastAPI under uvicorn. Starts after `migrate` exits. |
| `worker`  | `meter_owner` | Folds deltas and maintains partitions.               |

Each service is added to `docker-compose.yml` in the commit that creates its
code (`migrate` in commit 3, `worker` in commit 7), so `docker compose up`
starts cleanly at every commit.

The seed is a separate command (`docker compose run --rm migrate usage-meter seed ...`, as in the README)
and is not part of `docker compose up`.

## 3. Data model

All timestamps are `timestamptz`. All bucketing is UTC.

### tenants and api_keys

```sql
CREATE TABLE tenants (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text        NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    id          text        PRIMARY KEY,           -- public key id, random
    tenant_id   bigint      NOT NULL REFERENCES tenants (id),
    secret_hash bytea       NOT NULL,              -- sha256(secret)
    scopes      text[]      NOT NULL,              -- subset of {ingest, read}
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
```

`meter_app` has no privileges on `tenants` or `api_keys`. It authenticates
through a `SECURITY DEFINER` function, owned by `meter_owner`, that returns
only the matching non-revoked row:

```sql
CREATE FUNCTION auth_lookup_key(p_key_id text)
RETURNS TABLE (tenant_id bigint, secret_hash bytea, scopes text[])
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp     -- pinned; pg_temp last
AS $$
    SELECT k.tenant_id, k.secret_hash, k.scopes
    FROM public.api_keys AS k             -- schema-qualified
    WHERE k.id = p_key_id AND k.revoked_at IS NULL
$$;

REVOKE EXECUTE ON FUNCTION auth_lookup_key(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION auth_lookup_key(text) TO meter_app;
```

The pinned `search_path`, with `pg_temp` last, stops a caller from shadowing
the table or an operator with its own objects. New functions are executable
by `PUBLIC` by default, hence the explicit `REVOKE`.

### events (raw, partitioned)

```sql
CREATE TABLE events (
    tenant_id   bigint      NOT NULL,
    occurred_at timestamptz NOT NULL,
    event_id    text        NOT NULL CHECK (length(event_id) BETWEEN 1 AND 128),
    meter       text        NOT NULL CHECK (length(meter) BETWEEN 1 AND 64),
    value       numeric     NOT NULL CHECK (value >= 0),
    properties  jsonb,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, occurred_at, event_id)
) PARTITION BY RANGE (occurred_at);
```

- Partitions are monthly: `events_y2026m12` holds `[2026-12-01, 2027-01-01)` UTC.
- No DEFAULT partition. The acceptance window (section 4) guarantees that the
  target partition exists. A DEFAULT partition that collects rows would block
  creating the matching real partition later.
- The PK order `(tenant_id, occurred_at, event_id)` serves both the
  `ON CONFLICT` check and "tenant X between t1 and t2" range scans, so the
  write path maintains only one index.
- No foreign key to `tenants`. `tenant_id` always comes from an authenticated
  key, and a per-row FK lookup would cost on the hot path.
- Format rules (meter name pattern, finite values, properties size) are
  enforced in the API. The DB checks are a cheap backstop.

### rollup_pending (delta queue)

```sql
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
CREATE INDEX ON rollup_pending (tenant_id, meter, bucket);

-- High insert/delete churn: vacuum by row count, not by table fraction.
ALTER TABLE rollup_pending SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold    = 5000,
    autovacuum_vacuum_cost_delay   = 0
);
```

The table is append-only from the API's side. It has no unique key, so
concurrent ingests never contend on it.

The per-table settings above only take effect when autovacuum looks at the
database, which by default is once every `autovacuum_naptime` (60 s). Under
load the queue churns about 5k rows/s, so dead rows piled up between visits
and slowed the fold's `ORDER BY id` scan (a 36 s fold and a 50 s stall in
docs/benchmarks.md). The compose stack therefore runs with
`autovacuum_naptime=1s`. A queue that does not depend on vacuum (rotating or
partitioned tables cleared with `TRUNCATE`) is future work.

### usage_hourly (rollup)

```sql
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
```

Only the worker and the seed write to it.

## 4. Ingest path

`POST /v1/events`, scope `ingest`.

```json
{
  "events": [
    {
      "event_id": "req-8f2c",
      "meter": "api_calls",
      "occurred_at": "2026-12-11T10:15:00Z",
      "value": "1",
      "properties": {"region": "ap-south-1"}
    }
  ]
}
```

Validation (any failure rejects the whole batch with 422 and per-index errors):

- 1 to 1000 events per batch. Unknown fields are rejected.
- Request body at most 1 MB, otherwise 413. The limit is enforced on the
  bytes actually read, so a chunked body without `Content-Length` is caught
  too; a `Content-Length` over the limit is rejected before reading.
  The limits overlap: 1000 events with 2 KB of properties each would be
  over 2 MB, so the body limit wins and such a batch gets a 413. Clients
  sending large properties must send smaller batches.
- `event_id`: 1 to 128 printable ASCII characters (0x20 to 0x7E).
- `meter`: `^[a-z0-9][a-z0-9_.-]{0,63}$`.
- `occurred_at`: required, an RFC 3339 string with an offset. Naive
  timestamps and epoch numbers are rejected. The server never fills it in,
  because it is part of the event's identity.
- Acceptance window: `now - 35 days <= occurred_at <= now + 5 minutes`, both
  ends inclusive. Both bounds are configurable (`ACCEPT_WINDOW_DAYS`,
  `FUTURE_SKEW_SECONDS`).
- `value`: finite, `>= 0`, and at most 40 significant digits (which also
  bounds the exponent, so values like `1e100000` never reach `numeric`). Send
  it as a string for exact decimals. JSON numbers are accepted but are parsed
  as floats, so they are only exact up to about 17 digits.
- `properties`: optional JSON object, at most 2 KB as compact UTF-8 JSON. It
  must not contain NUL characters (`jsonb` cannot store `\u0000`) or
  non-finite numbers. Stored, not aggregated.

The request schema is declared with `openapi_extra` (the endpoint reads the
raw body itself), so it shows in `/docs`.

Errors use FastAPI's standard 422 shape, with the batch index in each `loc`:
`{"detail": [{"loc": ["body", "events", 3, "value"], "msg": "...", "type": "..."}]}`.
Input values are not echoed back.

Database unavailability, on any endpoint including the auth lookup, is
answered with `503 {"detail": "Database unavailable, retry later"}` and
`Retry-After: 5` by one app-wide exception handler. That covers connection
failures, a lost connection (SQLSTATE class 08), pool acquire timeouts
(`DB_ACQUIRE_TIMEOUT`, default 5 s), too many connections, and server
startup or shutdown. Only connection-type OS errors count:
`ConnectionError`, `TimeoutError`, `socket.gaierror`, and asyncio's plain
`OSError("Multiple exceptions: ...")`, which it raises when every address of
a host (for `localhost`, `::1` and `127.0.0.1`) refuses. Any other `OSError`
(a full disk, a missing file) stays an ordinary 500. A statement timeout is
deliberately not mapped either: it is about the request, not availability.

Idempotency contract: an event's identity is `(event_id, occurred_at)` within
a tenant. Retrying the same payload is always safe. Resending the same identity
with a different meter or value is a client bug: the first write wins and the
event counts as a duplicate. Within one batch, the first occurrence wins.

The insert is one statement inside a short transaction, opened by the
`tenant_txn` helper (`BEGIN` plus `set_config`). The statement below is what
the code runs.

```sql
BEGIN;
SELECT set_config('app.tenant_id', $1::text, true);   -- for RLS

WITH ins AS (
    INSERT INTO events (tenant_id, event_id, meter, occurred_at, value, properties)
    SELECT $1, e.event_id, e.meter, e.occurred_at, e.value, e.properties::jsonb
    FROM unnest($2::text[], $3::text[], $4::timestamptz[], $5::numeric[], $6::text[])
         WITH ORDINALITY AS e(event_id, meter, occurred_at, value, properties, ord)
    ORDER BY e.occurred_at, e.event_id, e.ord  -- same lock order across batches;
                                               -- first occurrence in a batch wins
    ON CONFLICT DO NOTHING
    RETURNING meter, occurred_at, value    -- only rows actually inserted
)
INSERT INTO rollup_pending
    (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)
SELECT $1, meter, date_trunc('hour', occurred_at, 'UTC'),
       sum(value), count(*), min(value), max(value)
FROM ins
GROUP BY meter, date_trunc('hour', occurred_at, 'UTC')
RETURNING event_count;

COMMIT;
```

- `accepted = sum(event_count)` over the returned rows, and
  `duplicates = batch size - accepted`. The response is `200 {accepted, duplicates}`.
- Duplicates inside one batch are fine with `DO NOTHING`.
- Without the `ORDER BY`, overlapping batches sent in parallel deadlock. The
  concurrency test reproduces this reliably when the line is removed.
- `properties` travel as `text[]` and are cast to `jsonb` in SQL.
- Deltas come only from rows that were actually inserted, so a retried batch
  adds nothing to the rollup.
- Events and their deltas commit together. A delta is visible if and only if
  its events are visible.
- asyncpg sends arrays with `unnest`: one round trip for the data, no
  `executemany`.

## 5. Rollup worker

The worker loops over one statement. If a batch comes back full, it runs
again immediately. Otherwise it sleeps `WORKER_IDLE_SLEEP` (default 0.5 s).

```sql
WITH batch AS (
    SELECT id
    FROM rollup_pending
    ORDER BY id
    LIMIT $1                       -- WORKER_BATCH_SIZE, default 5000
    FOR UPDATE SKIP LOCKED
),
drained AS (
    DELETE FROM rollup_pending p
    USING batch b
    WHERE p.id = b.id
    RETURNING p.tenant_id, p.meter, p.bucket,
              p.value_sum, p.event_count, p.value_min, p.value_max
),
grouped AS (
    SELECT tenant_id, meter, bucket,
           sum(value_sum)   AS value_sum,
           sum(event_count) AS event_count,
           min(value_min)   AS value_min,
           max(value_max)   AS value_max
    FROM drained
    GROUP BY tenant_id, meter, bucket
)
INSERT INTO usage_hourly AS u
    (tenant_id, meter, bucket, value_sum, event_count, value_min, value_max)
SELECT tenant_id, meter, bucket, value_sum, event_count, value_min, value_max
FROM grouped
ORDER BY tenant_id, meter, bucket
ON CONFLICT (tenant_id, meter, bucket) DO UPDATE
SET value_sum   = u.value_sum + EXCLUDED.value_sum,
    event_count = u.event_count + EXCLUDED.event_count,
    value_min   = LEAST(u.value_min, EXCLUDED.value_min),
    value_max   = GREATEST(u.value_max, EXCLUDED.value_max),
    updated_at  = now();
```

Why it is correct:

- Exactly once: the delete and the upsert are in one transaction. A delta
  is either still pending or already added, never both and never neither.
- `GROUP BY` first, so a batch never touches the same `usage_hourly` row twice.
  Without it, Postgres raises "ON CONFLICT DO UPDATE command cannot affect row
  a second time".
- `ORDER BY` key, so concurrent workers lock `usage_hourly` rows in the same
  order and cannot deadlock.
- `SKIP LOCKED` lets several workers drain in parallel. Sum, count, min and
  max all merge in any order.
- Deltas from uncommitted ingests are not visible yet and get folded in a
  later round.

In the code, `upserted` is one more CTE (`... RETURNING 1`) and the statement
ends with `SELECT (SELECT count(*) FROM drained), (SELECT count(*) FROM
upserted)`, so the worker knows whether the batch was full. It is still one
statement, so one transaction.

The worker (`usage-meter worker`, the `worker` compose service, as
`meter_owner` on one connection) also:

- Keeps event partitions in place from the month of
  `now() - ACCEPT_WINDOW_DAYS` to 3 months ahead, at startup and then hourly
  (section 8). Concurrent workers are safe: `ensure_events_partition` takes
  its own advisory lock on the create path.
- Never lets partition upkeep block ingest or stop the fold. Creating a
  partition needs an exclusive lock on `events`, which waits behind any open
  transaction on `events`, and every new ingest and read queues behind that
  wait. So each upkeep attempt runs with `lock_timeout = 2s`. On
  `LockNotAvailableError` the worker logs a warning, keeps folding and tries
  again at the next hourly check. Partitions are kept 3 months ahead, so a
  skipped hour is harmless. The worst case for ingest is a 2 s stall while
  an attempt waits.
- Logs rollup lag (`now() - min(created_at)` in `rollup_pending`), the queue
  depth and the deltas folded since the last report on idle ticks, at most
  every 10 s so an idle worker does not log twice a second.
- On SIGTERM or SIGINT, finishes the fold in progress and exits 0.
- Does not reconnect: any other database error ends the process, and the supervisor
  (compose `restart: unless-stopped`) starts a new one. Nothing is lost,
  because a fold that did not commit leaves its deltas pending.

## 6. Read path

`GET /v1/usage?meter=api_calls&meter=storage_gb_hours&from=...&to=...&granularity=day`,
scope `read`.

- `from` (inclusive) and `to` (exclusive) are required, timezone-aware, on a
  whole UTC hour (any offset is fine if the instant is on the hour), with
  `from < to`, and span at most 400 days (`USAGE_MAX_RANGE_DAYS`).
- `meter` is optional and repeatable, using the same pattern as ingest.
  Omitted means all meters.
- `granularity` is required: `hour`, `day`, `month` or `total`. Day and month
  are UTC.
- Partial periods: only usage inside `[from, to)` is counted. With `day` or
  `month`, if `from` or `to` falls inside a day or month (they only need to
  be whole hours), the first or last period is clipped to the range, and its
  `period_start` is still the start of that UTC day or month. For example,
  `from=...T10:00:00Z` with `granularity=day` returns a period starting at
  `T00:00:00Z` that covers only 10:00-24:00. Callers wanting whole periods
  align `from`/`to` to day or month boundaries. This is stated in the
  `/v1/usage` OpenAPI description too.
- Invalid parameters give a 422 in FastAPI's shape, with `loc` naming the
  parameter (`["query", "from"]`, `["query", "meter", 0]`, ...).
- Response: `{"from", "to", "granularity", "data": [{"meter", "period_start",
  "sum", "count", "min", "max"}]}`, ordered by meter then period.
  `period_start` is omitted for `total`. Decimals (`sum`, `min`, `max`) are
  JSON strings to keep them exact.

One statement, so one snapshot sees each delta exactly once: either in
`usage_hourly` or in `rollup_pending`.

```sql
SELECT meter,
       date_trunc($5::text, bucket, 'UTC') AS period_start,  -- $5: hour | day | month
       sum(value_sum)                 AS value_sum,
       sum(event_count)::bigint       AS event_count,
       min(value_min)                 AS value_min,
       max(value_max)                 AS value_max
FROM (
    SELECT meter, bucket, value_sum, event_count, value_min, value_max
    FROM usage_hourly
    WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3
      AND meter = ANY($4)
    UNION ALL
    SELECT meter, bucket, value_sum, event_count, value_min, value_max
    FROM rollup_pending
    WHERE tenant_id = $1 AND bucket >= $2 AND bucket < $3
      AND meter = ANY($4)
) AS src
GROUP BY 1, 2
ORDER BY 1, 2;
```

When no meter is given, the store uses a second variant of the statement
without the `meter = ANY($4)` filter (the unit then moves to `$4`). It does
not use an `$4 IS NULL OR ...` condition, which can stop a generic prepared
plan from using the meter column of the index. `total` uses the same shape
without the `period_start` column, grouped by meter only. That makes four
statements in all, built once from fixed fragments in `store/usage.py`. The
query runs inside `tenant_txn`, so RLS applies as well as the explicit
`tenant_id = $1`.

Plans (EXPLAIN ANALYZE as `meter_app`, 432k `usage_hourly` rows and 29k
`rollup_pending` rows over 200 tenants): both variants use
`usage_hourly_pkey` and `rollup_pending_tenant_meter_bucket_idx` with
`tenant_id`, `meter` (when filtered) and the `bucket` range as index
conditions, in custom and generic plans alike. There are no sequential
scans. The RLS predicate turns into a one-time filter
(`current_setting('app.tenant_id')::bigint = $1`), because the planner
derives it from `tenant_id = $1`.

A raw event listing endpoint is out of scope for v1. Raw rows exist for
audit and verification.

## 7. Auth and tenant isolation

API keys

- Format: `um_<key_id>_<secret>`. `key_id` is 12 random lowercase base32
  characters (`[a-z2-7]`, no underscores). `secret` is 32 random bytes,
  base64url without padding: exactly 43 characters, which may include `_`.
  Parsing splits on `_` with `maxsplit=2`. Anything that does not match this
  exact shape is rejected before any database lookup.
- Only `sha256` of the secret's 43-character text is stored. Keys are
  high-entropy random values, so a slow password hash would add latency
  without adding safety. Every request compares the hashes with
  `hmac.compare_digest`.
- Sent as `Authorization: Bearer <key>`.
- Scopes: `ingest` and `read`. A key may hold one or both.
- Each API process has a cache keyed by `key_id`. It holds the looked-up row
  (`tenant_id`, `secret_hash`, `scopes`), or the fact that there is no row,
  never a valid/invalid verdict, so a wrong secret never passes because of
  the cache. Found rows live 60 s and unknown `key_id`s 5 s. It is an LRU
  capped at 10,000 entries, so random keys cannot grow memory without bound.
  Revoking a key takes effect within 60 s.
- That 60 s applies to each API process on its own: every uvicorn worker has
  its own cache, so after a revoke each worker may accept the key until its
  cached row expires. There is no cross-process invalidation in v1; anything
  stricter would need a shared signal (for example `LISTEN/NOTIFY`).
- `require_scope("ingest" | "read")` is the FastAPI dependency. It returns a
  `Principal(tenant_id, key_id, scopes)`. Every authentication failure
  (missing header, other scheme, malformed, unknown, revoked, wrong secret)
  gets the same `401 {"detail": "Invalid or missing API key"}` with
  `WWW-Authenticate: Bearer`. A valid key without the scope gets 403.
- CLI, as `meter_owner`: `create-tenant NAME` prints the id.
  `create-key --tenant ID --scopes ingest,read` prints the full key once on
  stdout; the note that it cannot be shown again goes to stderr.
  `revoke-key KEY_ID`.

Isolation, in layers

1. `tenant_id` comes only from the authenticated key, never from the path,
   query or body.
2. Every query filters on `tenant_id` explicitly.
3. Postgres RLS on `events`, `rollup_pending` and `usage_hourly`:

   ```sql
   ALTER TABLE events ENABLE ROW LEVEL SECURITY;
   CREATE POLICY tenant_isolation ON events
       USING (tenant_id = current_setting('app.tenant_id')::bigint)
       WITH CHECK (tenant_id = current_setting('app.tenant_id')::bigint);
   ```

   - If `app.tenant_id` was never set, `current_setting` raises an error. After
     a transaction that used `set_config(..., true)` ends, the setting reads as
     an empty string, and the `::bigint` cast raises an error. Both cases fail
     closed.
   - `meter_app` has privileges only on the partitioned parent, never on the
     partitions, so it cannot bypass the parent's policies.
   - A tenant setting cannot leak to the next request on a pooled connection,
     for two independent reasons: `tenant_txn` sets it transaction-local, and
     asyncpg's pool runs `RESET ALL` when a connection is released.
     `tests/test_tenant_isolation.py` checks each layer on its own.

Roles

| Role          | Used by                       | Privileges                                                                                          |
|---------------|-------------------------------|-----------------------------------------------------------------------------------------------------|
| `meter_owner` | migrate, worker, seed, CLI    | Owns the schema. As table owner it is not subject to RLS (no `FORCE ROW LEVEL SECURITY`).           |
| `meter_app`   | api                           | `INSERT, SELECT` on `events` and `rollup_pending`, `SELECT` on `usage_hourly`, `EXECUTE` on `auth_lookup_key`. No `DELETE` or `UPDATE` anywhere. `statement_timeout = 5s`. |

In docker compose, `docker/initdb/01-roles.sql` creates both roles on first
start and makes `meter_owner` the database owner. Other deployments run the
same SQL once by hand. Database and schema privileges are set by migration
0001, not by the init script, so every database gets them, including test
databases: `PUBLIC` loses `CONNECT` on the database and `USAGE` on the
`public` schema, and `meter_app` gets exactly those two back.

Settings hold two separate DSNs: `APP_DATABASE_URL` (`meter_app`, used by the
API only) and `OWNER_DATABASE_URL` (`meter_owner`, used by `migrate` and the
other owner commands). In docker compose each service receives only the DSN
it needs. The API container gets no owner or superuser credentials.

## 8. Partitions and retention

- `ensure_events_partition(month date) -> boolean` creates the partition for
  the month containing `month` if it is missing, and returns whether it
  created one. `ensure_events_partitions(from, to) -> integer` covers every
  month from `from` to `to` inclusive and returns the number created. Both are
  plpgsql functions owned by `meter_owner`, with `EXECUTE` revoked from
  `PUBLIC`. No pg_partman dependency.
  - Bounds are built in UTC with `make_timestamptz(y, m, 1, 0, 0, 0, 'UTC')`,
    never from a date cast, which would follow the session `TimeZone`.
  - The catalog (`pg_inherits`) is checked first, so a call for an existing
    month takes no lock on `events`. Only the create path takes a
    transaction-level advisory lock and checks again, so concurrent callers
    cannot race to create the same partition.
  - Creating a partition takes an ACCESS EXCLUSIVE lock on `events`.
    `partitions.ensure_event_partitions` (used by migrate and the worker)
    therefore runs each call in its own transaction with
    `SET LOCAL lock_timeout = '2s'`. If a missing month cannot get the lock
    in time, the call raises `LockNotAvailableError` and creates nothing.
    The worker retries at its next hourly check (section 5); migrate fails
    loudly, and you rerun it.
- Required range: every month from the month of `now() - ACCEPT_WINDOW_DAYS`
  through 3 months after the current month. Starting at the current month
  would not be enough: on a fresh install, valid late events from last month
  would find no partition and fail with a 500.
- Migration `0002_events.sql` calls `ensure_events_partitions` for that range
  using the default 35-day window, so the partitions exist before the API
  serves its first request.
- `usage-meter migrate` re-ensures the same range on every run, computed
  from the configured `ACCEPT_WINDOW_DAYS`, so a window above 35 days is
  covered before the API starts. The worker re-ensures it at startup and
  then hourly (section 5), which covers a long time between migration and
  start. The seed creates the older months it needs.
- Retention is manual in v1: `DROP TABLE events_yYYYYmMM` for a partition
  whose whole range lies outside the acceptance window. Dropping a partition
  inside the window would make valid late events fail. `usage_hourly` keeps
  its rows when raw partitions are dropped, and `verify-rollup` can then only
  check the retained range.

Closing billing periods: an event can arrive up to 35 days late, so a month's
usage is final only 35 days after the month ends. Invoicing on top of this
service must either wait that long or handle adjustments.

## 9. Operational commands

- `usage-meter migrate`: applies the numbered SQL files shipped in the
  package (`src/usage_meter/migrations/NNNN_description.sql`, loaded with
  `importlib.resources`, so they are in the installed image), as `meter_owner`.
  In docker compose it is the one-shot `migrate` service. The `api` service
  starts only after it completes successfully.
  - `schema_migrations(version, filename, checksum, applied_at)`. The checksum
    is the SHA-256 of the file bytes.
  - Each file runs in its own transaction together with its
    `schema_migrations` row. A failing file leaves nothing behind.
  - A session-level `pg_advisory_lock` is held for the whole run, so
    concurrent runs apply each file exactly once.
  - Fails loudly, and applies nothing, if an applied file's checksum has
    changed, an applied file is missing from the build, a pending file is
    older than the newest applied one, or the connected role is not the
    database owner. Applied migrations are never edited; fixes go in a new
    file.
- `usage-meter verify-rollup [--tenant ID] [--from TIME --to TIME]`: in one
  statement, a `FULL OUTER JOIN` of raw aggregates from `events` against
  `usage_hourly` plus `rollup_pending`, per tenant, meter and UTC hour,
  compared with `IS DISTINCT FROM` on sum, count, min and max. One statement
  means one snapshot, so it is exact while ingest and folds keep running.
  `--from`/`--to` must be timezone-aware and on a whole UTC hour (otherwise
  exit 2), because they filter `occurred_at` on one side and `bucket` on the
  other. Prints up to 1000 mismatches on stdout, a summary on stderr, and
  exits 1 if there are any.
  This is our correctness check: tests and the load test both finish with it.

## 10. Seed (50M events)

`usage-meter seed --events N --months M --tenants T [--jobs J] [--keys-out FILE] [--reset]`

- Runs as `meter_owner`, writes directly with SQL and bypasses the API, the
  acceptance window and `rollup_pending`.
- Tenants `seed-tenant-NNNN`. Size weight is `1/rank` (Zipf, exponent 1), so
  a few large tenants hold a large share of events and there is a long tail.
  Each tenant gets 3 to 5 meters, drawn with a fixed random seed.
- Months are the last M calendar months in UTC, including the current one up
  to "now". Event counts are allocated exactly (largest remainder): to months
  in proportion to the time each covers, then to tenants by weight. No event
  is in the future.
- Deterministic: every row value (`occurred_at`, `event_id` = `sYYYYMM-n`,
  `meter`, `value`, `properties`) is a pure function of the tenant's rank,
  the month and the row number. It never depends on database ids or
  `random()`, so the same inputs and the same "now" give the same data.
- Each month is one `INSERT ... SELECT` from `unnest(tenants)` with a
  `LATERAL generate_series` (bigint), written straight into that month's
  partition and ordered by `(tenant_id, occurred_at)`, so the primary key is
  appended to instead of split. Months load in parallel (`--jobs`, default
  4), each on its own connection and partition, so jobs do not contend.
  Seed sessions use `synchronous_commit = off` and `work_mem = 512MB`: a
  month sorts in memory at about 95 MB per million rows, and with 4 jobs that
  can add up to 2 GB.
- `properties` is `{"region": "rN"}` on every tenth row, null otherwise.
- Prints rows and seconds per month, then the load total.
- Then builds `usage_hourly` with one `INSERT ... SELECT ... GROUP BY`
  ordered by key, over the seed tenants, without going through
  `rollup_pending`. Then `VACUUM ANALYZE events` and `usage_hourly`. Prints
  the total time and the table and index sizes.
- `--keys-out FILE` writes an ingest+read key per seed tenant as JSON
  (`{"tenants": [{"tenant_id", "rank", "events", "meters", "key"}]}`, largest
  first) with mode 0600, for the load test. `.seed-keys.json` is gitignored.
- If seed tenants already exist, the seed refuses to run unless `--reset` is
  given. `--reset` truncates every data table (`RESTART IDENTITY`) when only
  seed tenants exist. Otherwise it deletes the seed tenants' rows, which is
  much slower at this size.
- Not atomic: each month commits on its own. A failed run leaves the seed
  tenants and any finished months behind, and `--reset` clears them.

If per-month loading turns out too slow, a possible improvement is: load each
month into a standalone table without indexes, build the PK, add a matching
CHECK constraint, then `ATTACH PARTITION`. This is decided by measurement, not
assumed up front.

## 11. Testing

Tests run against a real Postgres, never mocks. The fixtures connect as the
`postgres` superuser to the compose `db` server (`TEST_ADMIN_DATABASE_URL`),
create a throwaway database owned by `meter_owner`, run the migrations there
as `meter_owner`, and drop the database at the end. The dev database is never
touched. If the server is not reachable, the database tests are skipped with
a message saying how to start it. Priority is correctness:

- Migrations: a second run applies nothing. A changed checksum fails.
  Concurrent runs apply each file once. A run as a non-owner is refused.
- Privileges: `meter_app` gets permission denied on `tenants` and `api_keys`
  but can call `auth_lookup_key`. A revoked key returns no row. Other roles
  cannot execute the function.

- Idempotency: retrying a batch accepts 0 rows and adds 0 to the rollup.
  Duplicates inside one batch count once.
- Concurrency: overlapping batches sent in parallel cause no deadlocks and
  give exact final counts.
- Fold is exactly once: several workers draining concurrently while ingest
  runs. At the end, `verify-rollup` reports no mismatches.
- Read invariant: while ingest and folds run concurrently, one statement
  comparing the merged read with raw aggregates must always show them equal.
- Tenant isolation: key A never sees tenant B, whether through the API or
  through RLS with a forgotten filter. A missing `app.tenant_id` fails closed.
  `meter_app` cannot touch partitions or `api_keys` directly.
- Validation: acceptance window edges, naive timestamps, batch limits, bad
  meter names, non-finite values.
- Partitions: creating them is idempotent, the boundaries are correct, and
  after migration a fresh database accepts an event from 35 days ago.

## 12. How we will measure

Target: about 10k events/s ingest with concurrent readers on a laptop. We
report what we actually measure, including results that miss the target.

- Record the environment: machine, CPU, RAM, Docker resource limits,
  Postgres version and non-default settings, uvicorn worker count, pool sizes.
- Dataset: the 50M-event seed (section 10), then `VACUUM ANALYZE`.
- Load test (`scripts/loadtest.py`, asyncio + httpx), configurable writers,
  readers, batch size and duration:
  - Writers send batches to seed tenants following the same skew. About 1% of
    batches are deliberate retries, to exercise the duplicate path.
  - Readers mix query shapes: a large tenant over 12 months by day, the last 24
    hours by hour, a small tenant's month total, and all meters.
  - A warmup period is excluded. The main configuration runs 3 times and we
    report the median run. Other configurations (more writers, read-heavy,
    bigger batches) run once each, and are reported as single runs.
- Reported per run:
  - Accepted events/s, and requests/s for ingest and for reads.
  - p50, p95 and p99 latency, computed separately for ingest and for each read
    shape from all recorded samples (not averages of percentiles).
  - Error and timeout counts.
  - Rollup lag and queue depth, sampled every second.
  - `verify-rollup` after the run, which must report 0 mismatches.
- `EXPLAIN (ANALYZE, BUFFERS)` on the key statements:
  - Ingest with a 1000-event batch.
  - Worker fold with a 5000-row batch.
  - Usage read: large tenant over 12 months, and small tenant over 1 month.
  - What we check: partition pruning, index use, how the RLS predicate
    shows up (in practice as a one-time filter,
    `current_setting('app.tenant_id')::bigint = $1`, derived from the
    explicit `tenant_id = $1`), and no sequential scans on hot paths.
- Results go into `docs/benchmarks.md`, with the commands used to reproduce
  them.

## 13. Future work

- Billing days in local time (needs 15-minute buckets for +5:30 and +5:45
  offsets, 4x the rollup rows).
- `rebuild-rollup`: recompute `usage_hourly` from raw events while traffic
  continues. This needs coordination with the worker folds (for example,
  folds pausing under an advisory lock) so that a rebuild does not overwrite
  a delta folded after its snapshot.
- A `drop-partitions` command for retention that refuses to touch the
  acceptance window, and later automatic retention.
- Strict global dedup on `(tenant_id, event_id)` regardless of `occurred_at`
  (a separate dedup table with a time window).
- Distinct counts (HLL), group-by on properties or declared dimensions.
- Daily or monthly rollup tables if multi-year reads get slow.
- Corrections and negative values. Billing period finalization.
- HTTP admin API, per-tenant rate limits, key last-used tracking.
- PgBouncer in transaction mode (needs asyncpg's statement cache turned off).
- Metrics endpoint (Prometheus or OpenTelemetry).
- Tenant deletion and data export.

## 14. Decision log

| # | Decision | Rationale | Rejected alternatives |
|---|----------|-----------|-----------------------|
| 1 | PK `(tenant_id, occurred_at, event_id)`, `occurred_at` required | Postgres requires the partition key in every unique constraint on a partitioned table. Retries resend the same payload. | Global dedup table (2 writes), hash partitioning by tenant (loses time pruning and cheap retention) |
| 2 | Monthly range partitions on `occurred_at`, no DEFAULT partition, 35-day acceptance window | Queries and retention follow event time. The window guarantees the target partition exists and defines when a period is closed. | `ingested_at` (no pruning on event-time queries), time partitions with tenant hash sub-partitions (too many partitions) |
| 3 | Append-only delta queue + worker fold + read-time merge | Ingest never contends on hot rollup rows. Folding is exactly once. Reads are exact and current. | Synchronous upsert (hot-row lock contention), triggers (same, hidden), watermark recompute (misses late or out-of-order commits, costly on busy buckets) |
| 4 | Hourly UTC buckets | Simple, and covers whole-hour offsets | 15-minute buckets (4x rows), deferred |
| 5 | Two roles, RLS on all tenant tables, API as `meter_app` | Defense in depth for the core guarantee. A forgotten filter fails closed. | App-only checks |
| 6 | Plain numbered SQL migrations with a small runner | Partition and RLS DDL is raw SQL anyway. Easy to review. | Alembic |
| 7 | `numeric` values, returned as strings | Exact sums for billing, including fractional units | `bigint` in minor units (faster, less flexible), float (inexact) |
| 8 | SHA-256 for API key secrets | High-entropy random keys. A slow hash only adds latency. | bcrypt or argon2 |

## 15. Repo layout

```
usage-metric-saas/
  README.md  LICENSE  pyproject.toml  uv.lock  .python-version  .env.example
  Dockerfile  .dockerignore  docker-compose.yml
  docker/initdb/01-roles.sql          # roles + database owner, first start only
  docker/initdb/02-pg-stat-statements.sql
  src/usage_meter/
    migrations/                       # package data: ships inside the installed image
      0001_tenants_api_keys.sql       # privileges, tenants, api_keys, auth_lookup_key
      0002_events.sql                 # partitioned table, partition functions,
                                      # initial partitions, RLS
      0003_rollups.sql                # rollup_pending, usage_hourly, RLS
      0004_pg_stat_statements.sql     # monitoring extension (warns if not superuser)
    config.py                         # pydantic-settings
    log.py                            # logging setup, per process
    db.py                             # pools, tenant_txn() sets app.tenant_id
    auth.py                           # key format, hashing, cache, FastAPI dependency
    schemas.py                        # request/response models
    migrate.py
    partitions.py                     # ensure_event_partitions (migrate and worker)
    admin.py                          # tenants and keys, as meter_owner
    verify.py                         # verify-rollup statement
    cli.py                            # serve, migrate, worker, create-tenant, create-key,
                                      # revoke-key, verify-rollup, seed
    seed.py
    api/    app.py  errors.py  ingest.py  usage.py  health.py
    store/  events.py  usage.py  rollup.py   # SQL for the hot paths, no ORM
    worker/ main.py                   # the fold loop
  tests/
    conftest.py  helpers.py
    test_health.py  test_migrate.py  test_privileges.py  test_events_schema.py
    test_auth.py  test_auth_unit.py  test_cli.py  test_ingest.py  test_db_unavailable.py
    test_rollup.py  test_usage_query.py  test_tenant_isolation.py  test_seed.py
  scripts/loadtest.py                 # closed-loop load generator + per-second sampler
  scripts/bench_report.py             # markdown tables from loadtest JSON
  scripts/explain_plans.py            # EXPLAIN of the hot statements, app SQL
  docs/design.md  docs/benchmarks.md
```

## 16. Commit history

The plan above was built in these commits (`git log` has the detail):

1. Skeleton: pyproject (uv, ruff, mypy, pytest), LICENSE, README stub, this
   document, .gitignore.
2. Dockerfile, docker compose (`db` and `api`), roles init script, config,
   `/healthz` and `/readyz`.
3. Migration runner and `migrate` service, tenants and api_keys,
   `auth_lookup_key`, owner DSN setting, real-Postgres test fixtures.
4. API key auth, CLI for tenants and keys, tests.
5. Partitioned events table with RLS, partition functions, initial
   partitions for the acceptance window, tests.
6. Ingest endpoint (events only), validation, idempotency and concurrency
   tests, app-wide 503 for database outages.
7. Rollup tables with RLS, ingest writes deltas, worker fold and `worker`
   service (including partition upkeep), `verify-rollup`, tests.
8. Usage query endpoint, read-invariant tests.
9. Tenant isolation test suite (tenant ids in requests, pooled-connection
   leaks, privilege allowlists).
10. Seed command and the seed benchmark.
11. Load test, EXPLAIN plans, pg_stat_statements, `docs/benchmarks.md`.
12. Rollup queue stall fix (`autovacuum_naptime=1s`) with a before/after A/B,
    and the API-workers read run.
13. README rewrite, verified from a fresh clone.
14. GitHub Actions CI.

Then a docs and robustness pass before the first public push: README and
benchmarks numbers reconciled, a lock timeout on partition upkeep, documented
partial periods in usage reads, and narrower 503 error mapping.
