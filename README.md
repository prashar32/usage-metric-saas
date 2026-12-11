# usage-meter

A usage-metering service for multi-tenant SaaS products. Tenants send usage
events over HTTP, and each tenant can query only its own usage, aggregated by
hour, day, month or in total.

Built with Python, FastAPI and PostgreSQL 15+. It is designed for 50M+ events
with heavy concurrent reads and writes.

> Status: early work in progress. Ingest, the hourly rollup, usage queries
> and the seed work; the load test and benchmarks are not built yet.

## Design

The full design, including the tradeoffs behind it, is in
[docs/design.md](docs/design.md). In short:

- Raw events live in a table range-partitioned by month on `occurred_at`.
  Writes are idempotent on `(tenant_id, occurred_at, event_id)`.
- Batch ingest is one SQL statement. It inserts the events and appends
  per-hour deltas to a small queue table.
- A worker folds those deltas into an hourly rollup, applying each delta
  exactly once.
- Usage reads merge the rollup and the pending queue in one statement, so
  results are exact and current.
- API keys map to tenants. Row-level security in Postgres enforces tenant
  isolation as a second layer behind the application checks.

## Quickstart

Requires Docker with Compose v2.24 or later.

```sh
docker compose up --build
```

This starts:

- `db`: PostgreSQL 17 on `127.0.0.1:5432`, with settings sized for a laptop
  (see the comments in `docker-compose.yml`).
- `migrate`: one-shot. Applies pending schema migrations as `meter_owner`,
  then exits.
- `api`: the HTTP API on `127.0.0.1:8000`. Starts only after `migrate` has
  finished successfully.
- `worker`: folds queued usage deltas into the hourly rollup and keeps event
  partitions in place. `docker compose stop worker` lets it finish the fold
  in progress before it exits.

Check that it is up:

```sh
curl http://127.0.0.1:8000/healthz   # process alive, does not touch the database
curl http://127.0.0.1:8000/readyz    # database reachable (503 if not)
```

No `.env` file is needed. To change passwords, ports, worker count or pool
sizes, copy `.env.example` to `.env` and edit it.

### Tenants and API keys

The admin commands run as `meter_owner`. In compose, run them through the
`migrate` service, which already has the owner connection settings:

```sh
docker compose run --rm migrate usage-meter create-tenant acme
# -> prints the tenant id, e.g. 1

docker compose run --rm migrate usage-meter create-key --tenant 1 --scopes ingest,read
# -> prints the key once: um_<key_id>_<secret>. It cannot be shown again.

docker compose run --rm migrate usage-meter revoke-key <key_id>
```

Results go to stdout and notes to stderr, so a key can be captured in a
script. Use `-T` so stdout is not mixed with a terminal:

```sh
KEY=$(docker compose run --rm -T migrate usage-meter create-key --tenant 1 --scopes ingest)
```

Clients send the key as `Authorization: Bearer <key>`. A revoked key may
still be accepted for up to 60 seconds, the API's key cache lifetime.

On the host, the same commands run as `uv run usage-meter create-tenant acme`
and so on, using `OWNER_DATABASE_URL`.

### Sending events

```sh
curl -X POST http://127.0.0.1:8000/v1/events \
  -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"events": [{"event_id": "req-1", "meter": "api_calls",
                   "occurred_at": "2026-12-11T10:15:00Z", "value": "1"}]}'
# -> {"accepted": 1, "duplicates": 0}; sending it again gives {"accepted": 0, "duplicates": 1}
```

Up to 1000 events and 1 MB per request. `occurred_at` must carry a timezone
offset and fall within the last 35 days (up to 5 minutes ahead). See
[docs/design.md](docs/design.md) section 4 for every validation rule, or
`/docs` for the request schema.

### Querying usage

```sh
curl -G http://127.0.0.1:8000/v1/usage -H "Authorization: Bearer $KEY" \
  --data-urlencode "from=2026-12-01T00:00:00Z" --data-urlencode "to=2026-12-12T00:00:00Z" \
  --data-urlencode "granularity=day" --data-urlencode "meter=api_calls"
# -> {"from": ..., "to": ..., "granularity": "day",
#     "data": [{"meter": "api_calls", "period_start": "2026-12-11T00:00:00Z",
#               "sum": "1", "count": 1, "min": "1", "max": "1"}]}
```

`from` and `to` must be whole UTC hours, at most 400 days apart. `granularity`
is `hour`, `day`, `month` (all UTC) or `total`. Omit `meter` for all meters,
or repeat it. Results include events the worker has not folded yet, so they
are exact as soon as ingest returns. Sums are decimal strings. Use
`--data-urlencode` (or `%2B`) for offsets such as `+05:30`.

### Checking the rollup

`verify-rollup` compares the hourly rollup (plus deltas not yet folded) with
the raw events, in one consistent snapshot, and exits 1 on any mismatch:

```sh
docker compose run --rm migrate usage-meter verify-rollup
docker compose run --rm migrate usage-meter verify-rollup --tenant 1 \
  --from 2026-12-01T00:00:00Z --to 2026-12-02T00:00:00Z
```

### Seeding a large dataset

`usage-meter seed` loads a deterministic, skewed dataset straight into the
database (a few large tenants, a long tail), builds the hourly rollup and
optionally writes one API key per seed tenant. It is a separate command, not
part of `docker compose up`. Mount the repo to get the keys file out of the
container:

```sh
docker compose run --rm -v "$PWD:/out" migrate usage-meter seed \
  --events 50000000 --months 12 --tenants 1000 --jobs 4 \
  --keys-out /out/.seed-keys.json
```

It needs roughly 10 GB of free disk at that size. It refuses to run again
over an existing seed unless you pass `--reset`. Timings from a real run are
in [docs/benchmarks.md](docs/benchmarks.md).

### Database roles and the initdb script

On first start, `docker/initdb/01-roles.sql` creates two roles:
`meter_owner` (owns the schema; used by migrations, the worker and the seed)
and `meter_app` (used by the API; restricted, and subject to row-level
security).

Database and schema privileges (only these two roles may connect or use the
`public` schema) are set by the first migration, not by the init script.

The Postgres image runs initdb scripts **only when the data volume is empty**.
Changing the role passwords in `.env` later has no effect on an existing
volume. To start over, delete the volume (this deletes all data):

```sh
docker compose down -v
```

### Connection budget

Each uvicorn worker has its own connection pool, so the API can open up to
`API_WORKERS x DB_POOL_MAX` connections (4 x 10 = 40 by default). Keep that
below Postgres `max_connections` (100), leaving room for the rollup worker,
migrations and psql sessions. The API logs the total at startup.

## Development

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run mypy
docker compose up -d db   # the database tests need it
uv run pytest
```

Database tests connect as the `postgres` superuser, create a throwaway
database for the run, and drop it at the end. The dev database is never
touched. If Postgres is not reachable, those tests are skipped with a message.
Set `TEST_ADMIN_DATABASE_URL` if your superuser DSN differs from the default
`postgresql://postgres:postgres_dev@localhost:5432/postgres`.

To run the API on the host against the compose database:

```sh
docker compose up -d db
uv run usage-meter migrate
uv run usage-meter serve
```

## License

MIT. See [LICENSE](LICENSE).
