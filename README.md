# qits-database-service

Reads the platform Postgres's own statistics and sends them as OTel metrics to qits-observability
(qits-4268). It has no UI; the landing app's observability section shows the metrics.

## How it works

- It connects with a role that has `pg_monitor` (`resources: postgresql-monitor:monitor`), never the
  superuser. Every session is read-only, has a 5 s statement timeout and is closed after use; one
  session at a time is open per database.
- Every 30 s (`QITS_DATABASE_SAMPLE_INTERVAL`) it reads the cluster through the `postgres` database:
  database sizes, WAL size and `pg_stat_wal`, connections per database and state against
  `max_connections`, the longest running and the blocked queries, the top statements of
  `pg_stat_statements`, transactions, cache hit ratio, temp files, deadlocks and checkpoints.
- Every 5 min (`QITS_DATABASE_TABLE_INTERVAL`) it walks every database for one size per table
  (`qits.db.table.size`, `pg_largeobject` included where it holds objects) and the dead tuples.
- Each series is labelled `application`: the app whose `resources:` line claims the database, read
  from qits-deployments (`GET /deployments/api/claims/databases`) every 5 min; `-` when unknown.
- It builds the OTLP request itself, because the Go SDK cannot set `Metric.metadata`, where each
  metric declares `qits.series-limit` and `qits.series-ttl` (3 intervals). `qits.db.table.size` also
  declares `qits.chart=pie` and `qits.chart.levels=database,table`. The address, resource and bearer
  are those of `qits-integrations-golib/telemetry`.
- Query labels come only from `pg_stat_statements`, whose text Postgres has already normalised
  (constants are `$1`, `$2`, …); the service never parses SQL. `pg_stat_activity.query` is never
  read: a running query is labelled by its `query_id` and the `pg_stat_statements` text of that id,
  or `-`. A text with the word `password`, or any CREATE or ALTER of a ROLE or USER, never becomes a
  label. Labels keep at most 120 characters.
- When Postgres is down it sends `qits.db.up 0` and keeps trying; its health stays up.
- When `pg_stat_statements` is missing it logs one warning and leaves those metrics out.

## API

- `GET /database/api/status` (qits:admin, qits:agent, qits:system): what the last samples found.
- `/database/q/health/*`, `/database/q/openapi`.

## Metrics

All names are under `qits.db.`: `up`, `database.size`, `wal.size`, `wal.records`, `wal.fpi`,
`wal.bytes`, `wal.buffers_full`, `connections`, `connections.max`, `queries.running`,
`queries.blocked`, `query.duration`, `queries`, `statement.calls`, `statement.time.total`,
`statement.time.mean`, `transactions`, `cache.hit_ratio`, `temp.files`, `temp.bytes`, `deadlocks`,
`dead_tuples`, `checkpoints`, `checkpoint.write_time`, `checkpoint.sync_time`,
`checkpoint.buffers_written`, `table.size`.

## Build and test

```bash
go vet ./...
go test -race ./...
```

The tests start an embedded Postgres (`qits-integrations-golib/pgtest`) and restart it once with
`pg_stat_statements` preloaded. The contract tests link libpact_ffi; on a workstation point
`CGO_LDFLAGS=-L<dir>` and `LD_LIBRARY_PATH=<dir>` at it. `QITS_GOLDEN_UPDATE=true` rewrites the golden
masters and pacts.
