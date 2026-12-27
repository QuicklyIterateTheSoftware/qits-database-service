# qits-database-service

Reads the platform Postgres's own statistics and sends them as OTel metrics to qits-observability
(qits-4268). It has no UI; the landing app's observability section shows the metrics.

## How it works

- It connects with a role that has `pg_monitor` (`resources: postgresql-monitor:monitor`), never the
  superuser. Every session is read-only, has a 5 s statement timeout and is closed after use; one
  session at a time is open per database.
- Every minute (`QITS_DATABASE_SAMPLE_INTERVAL`) it reads the cluster-wide numbers through the
  `postgres` database: up, `max_connections`, the longest running queries, WAL size and
  `pg_stat_wal`, and checkpoints.
- Every 5 min (`QITS_DATABASE_TABLE_INTERVAL`) it sends everything with series per database: it
  walks every database for one size per table (`qits.db.table.size`, `pg_largeobject` included where
  it holds objects; a partitioned table is one table, its partitions summed) and the dead tuples, and
  reads database sizes, connections per database and state, running and blocked queries, queries,
  transactions, cache hit ratio, temp files and deadlocks.
- Every 10 min (`QITS_DATABASE_STATEMENT_INTERVAL`) it sends the top statements of
  `pg_stat_statements`: at most 10 per database (`QITS_DATABASE_TOP_STATEMENTS`), half by total
  time, half by mean time.
- Its own runtime metrics (Go, process, container, HTTP) go out every 5 min
  (`QITS_DATABASE_RUNTIME_METRIC_INTERVAL`), since they use the same store budget.
- Each series is labelled `application`: the app whose `resources:` line claims the database, read
  from qits-deployments (`GET /deployments/api/claims/databases`) every 5 min; `-` when unknown.
- It builds the OTLP request itself, because the Go SDK cannot set `Metric.metadata`, where each
  metric declares `qits.series-limit` and `qits.series-ttl` (3 of its own intervals). The address
  and bearer are those of `qits-integrations-golib/telemetry`. Of the resource it sends only the
  attributes that choose the source (`service.name`, `qits.repository.id`, `qits.workspace.id`); see
  "Store budget".
- These metrics declare `qits.chart=pie` with `qits.chart.levels`, so the landing app draws them as
  pies: `table.size` (`database,table`), `connections` (`database,state`), `statement.calls`
  (`database,query`), and `database.size`, `queries`, `queries.running`, `queries.blocked` and
  `deadlocks` (`database`).
- Query labels come only from `pg_stat_statements`, whose text Postgres has already normalised
  (constants are `$1`, `$2`, …); the service never parses SQL. `pg_stat_activity.query` is never
  read: a running query is labelled by its `query_id` and the `pg_stat_statements` text of that id,
  or `-`. A text with the word `password`, or any CREATE or ALTER of a ROLE or USER, never becomes a
  label. Labels keep at most 120 characters.
- Without an idp client (a run started by hand) it sends no telemetry at all: the database metrics
  are read but not sent, and it logs one warning.
- When Postgres is down it sends `qits.db.up 0` and keeps trying; its health stays up.
- When `pg_stat_statements` is missing it logs one warning and leaves those metrics out.

## API

- `GET /database/api/status` (qits:admin, qits:agent, qits:system): what the last samples found.
- `/database/q/health/*`, `/database/q/openapi`.

## Metrics

All names are under `qits.db.`: `up`, `database.size`, `wal.size`, `wal.records`, `wal.fpi`,
`wal.bytes`, `wal.buffers_full`, `connections`, `connections.max`, `queries.running`,
`queries.blocked`, `query.duration`, `queries`, `statement.calls`, `statement.time.total`,
`transactions`, `cache.hit_ratio`, `temp.files`, `temp.bytes`, `deadlocks`,
`dead_tuples`, `checkpoints`, `checkpoint.write_time`, `checkpoint.sync_time`,
`checkpoint.buffers_written`, `table.size`.

`connections` has four states: `active` (with `fastpath function call`), `idle`, `idle in
transaction` (with `aborted`) and `other`. There is no `statement.time.mean`: it is
`statement.time.total / statement.calls`.

## Store budget

qits-observability keeps 5 MiB of metric points per source, in a ring of 10 segments
(`RingConfig.KindQuotaBytes` in qits-observability-goservice). When a segment is full the oldest is
emptied, so only 9 segments, 4,718,592 bytes, are sure to be kept. A series is readable only while
its newest point is in them. It counts each point with `MetricPointBytes`
(`internal/telemetry/size.go`): 48 bytes, plus 2 bytes per character of name, description, unit,
type, temporality and service name, plus 48 bytes and 2 per character for every attribute and every
resource attribute. `internal/budget` does the same count, checked against points it stored.

Measured on 2026-12-20 (43 databases, 1,650 tables): the service sent 2,131 series every 30 s, and
the full resource (7 attributes, 824 bytes) on every point. One 30 s batch was 3,207,604 bytes,
1,000 to 1,700 bytes a point. The ring wrapped after about 40 s, so the table sizes, sent every 5
min, were never readable.

Now, for the same estate (`internal/collector/budget_test.go`, worst case of 10 statements in each
database, 105-character labels):

| Batch | Every | Points | Bytes | Bytes in 15 min |
| --- | --- | --- | --- | --- |
| cluster-wide (10 running queries) | 1 min | 22 | 14,090 | 211,350 |
| per database and tables (393 tables) | 5 min | 1,038 | 646,074 | 1,938,222 |
| top statements (2 × 430) | 10 min | 860 | 818,000 | 1,227,000 |
| own runtime metrics (58 series) | 5 min | 58 | 81,700 | 245,100 |
| all | | | | 3,621,672 |

A point costs 300 to 380 bytes cluster-wide, 520 to 670 per database or table, and 935 to 967 per
statement. The ring wraps after 19 min 33 s, almost 4 table intervals; the test fails below 3. There
is room for about 546 more tables.

What made it fit:

- Only `service.name` (and the workspace keys) of the resource: about 700 bytes less per point.
- Partitions summed into their table: qits-observability's ring alone has 1,260 partitions (42
  sources × 3 kinds × 10 segments). With every partition as its own table, the ring would wrap after
  11 min 31 s.
- Everything per database every 5 min instead of 30 s; only the few cluster-wide series every minute.
- Top statements every 10 min, at most 10 per database instead of 20, and no mean time series.
- Connections in 4 states instead of 6.
- The service's own runtime metrics every 5 min instead of 1 min.

## Build and test

```bash
go run qits.wohlben.eu/qits-integrations-golib/openapigen generate   # after a change in docs/openapi.yml
go vet ./...
go test -race ./...
```

`docs/openapi.yml` is the source of the API: `internal/apigen` is generated from it and committed with
it (qits-4859). The release refuses stale code, and any route registered by hand that
`openapigen.yaml` does not name with a reason.

The tests start an embedded Postgres (`qits-integrations-golib/pgtest`). The packages that need
`pg_stat_statements` each start a second Postgres from the same binaries with it preloaded, and stop it
at the end. The contract tests link libpact_ffi; on a workstation point `CGO_LDFLAGS=-L<dir>` and
`LD_LIBRARY_PATH=<dir>` at it. `QITS_GOLDEN_UPDATE=true` rewrites the golden masters and pacts.
