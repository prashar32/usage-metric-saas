# usage-meter

A usage-metering service for multi-tenant SaaS products. Tenants send usage
events over HTTP, and each tenant can query only its own usage, aggregated by
hour, day, month or in total.

Built with Python, FastAPI and PostgreSQL 15+. It is designed for 50M+ events
with heavy concurrent reads and writes.

> Status: early work in progress. Nothing here is usable yet.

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

Coming soon: `docker compose up` will start Postgres, run migrations and start
the API and the rollup worker.

## Development

Requires [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
```

## License

MIT. See [LICENSE](LICENSE).
