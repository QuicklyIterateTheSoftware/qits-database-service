// Package collector reads Postgres on two schedules and sends what it read
// to qits-observability:
//
//   - every sample interval (60 s by default) the few cluster-wide numbers:
//     up, max connections, the running query durations, WAL and checkpoints;
//   - every table interval (5 min by default) everything with series per
//     database: the walk over every database for one size per table and the
//     dead tuples, database sizes, connections, running and blocked queries,
//     throughput, cache hit ratio, temp files and deadlocks;
//   - every statement interval (10 min by default) the top statements.
//
// qits-observability keeps 5 MiB of metric points per source. The split
// keeps the table sizes readable for more than three table intervals; the
// README has the arithmetic, and budget_test.go checks it.
//
// When Postgres cannot be reached it sends qits.db.up = 0 and tries again on
// the next sample. Every metric declares its own series limit and a TTL of
// three intervals, so the per-sender shared limit stays free for the
// service's runtime metrics, and series of a dropped table, database or
// query go away soon after.
package collector

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-database-service/internal/postgres"
)

// Reader reads Postgres. *postgres.Reader is one.
type Reader interface {
	Primary() string
	Cluster(ctx context.Context) (*postgres.Cluster, error)
	Statements(ctx context.Context, database string, ids []int64, top bool) (*postgres.Statements, error)
	Tables(ctx context.Context) (*postgres.Tables, error)
}

// Owners names the application of a database. *owners.Cache is one.
type Owners interface {
	Application(database string) string
	Available() bool
}

// Sink sends a batch of metrics. *otlpsend.Sender is one.
type Sink interface {
	Send(ctx context.Context, batch []metrics.Metric) error
}

// Options configure a Collector.
type Options struct {
	Reader Reader
	Owners Owners
	// Sink receives every batch; with nil, nothing is sent (no endpoint).
	Sink           Sink
	Log            *slog.Logger
	SampleInterval time.Duration
	TableInterval  time.Duration
	// StatementInterval is how often the top statements are sent.
	StatementInterval time.Duration
	// StatementsDatabase holds pg_stat_statements; empty: the one the table
	// walk finds, else the primary database.
	StatementsDatabase string
	TopQueries         int
	TopStatements      int
}

// Collector runs the two schedules.
type Collector struct {
	o Options

	mu           sync.Mutex
	foundStmtDB  string
	prevBlocks   map[string][2]int64
	status       Status
	stmtWarned   bool
	exportWarned bool
	downWarned   bool
}

// New builds a Collector.
func New(o Options) *Collector {
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.SampleInterval <= 0 {
		o.SampleInterval = time.Minute
	}
	if o.TableInterval <= 0 {
		o.TableInterval = 5 * time.Minute
	}
	if o.StatementInterval <= 0 {
		o.StatementInterval = 10 * time.Minute
	}
	return &Collector{o: o, prevBlocks: map[string][2]int64{}}
}

// Run samples at once and then on all three schedules, until ctx ends.
func (c *Collector) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); every(ctx, c.o.SampleInterval, c.Sample) }()
	go func() { defer wg.Done(); every(ctx, c.o.TableInterval, c.SampleTables) }()
	go func() { defer wg.Done(); every(ctx, c.o.StatementInterval, c.SampleStatements) }()
	wg.Wait()
}

func every(ctx context.Context, interval time.Duration, fn func(context.Context)) {
	fn(ctx)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fn(ctx)
		}
	}
}

// Status is what the last samples found, for the status API.
type Status struct {
	// Up tells whether the last sample reached Postgres.
	Up bool `json:"up"`
	// ServerVersion is Postgres's server_version.
	ServerVersion string `json:"serverVersion"`
	// LastSampleAt and LastTableSampleAt are when the last successful
	// samples ended; null before the first.
	LastSampleAt      *time.Time `json:"lastSampleAt"`
	LastTableSampleAt *time.Time `json:"lastTableSampleAt"`
	// Databases and Tables are the counts of the last table walk.
	Databases int `json:"databases"`
	Tables    int `json:"tables"`
	// StatementsAvailable tells whether pg_stat_statements could be read.
	StatementsAvailable bool `json:"statementsAvailable"`
	// StatementsDatabase is the database it is read from.
	StatementsDatabase string `json:"statementsDatabase"`
	// OwnersAvailable tells whether the database owners could be read from
	// qits-deployments.
	OwnersAvailable bool `json:"ownersAvailable"`
	// LastError is the last failure to read Postgres or to send; empty
	// when the last sample and send worked.
	LastError string `json:"lastError"`
}

// Status is a copy of the current status.
func (c *Collector) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.status
	if c.o.Owners != nil {
		s.OwnersAvailable = c.o.Owners.Available()
	}
	return s
}

// SetStatus replaces the status; for tests and golden masters.
func (c *Collector) SetStatus(s Status) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.status = s
}

func (c *Collector) statementsDatabase() string {
	if c.o.StatementsDatabase != "" {
		return c.o.StatementsDatabase
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.foundStmtDB != "" {
		return c.foundStmtDB
	}
	return c.o.Reader.Primary()
}

func (c *Collector) app(database string) string {
	if c.o.Owners == nil {
		return "-"
	}
	return c.o.Owners.Application(database)
}

func (c *Collector) ttl(interval time.Duration) time.Duration { return 3 * interval }

// Sample reads the cluster once and sends the fast metrics: up, max
// connections, the running query durations, WAL and checkpoints. All of them
// are cluster-wide or few, so they are cheap to send every minute.
func (c *Collector) Sample(ctx context.Context) {
	cl, err := c.o.Reader.Cluster(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		c.mu.Lock()
		c.status.Up, c.status.LastError = false, err.Error()
		c.mu.Unlock()
		if !c.downWarned {
			c.o.Log.Warn("cannot read Postgres; reporting qits.db.up 0 and trying again", "error", err)
			c.downWarned = true
		}
		c.send(ctx, []metrics.Metric{c.up(0)})
		return
	}
	if c.downWarned {
		c.o.Log.Info("reading Postgres again")
		c.downWarned = false
	}
	db := c.statementsDatabase()
	st, err := c.o.Reader.Statements(ctx, db, runningIDs(cl.Running), false)
	available := err == nil
	var texts map[int64]string
	switch {
	case err == nil:
		texts = st.Texts
		if c.stmtWarned {
			c.o.Log.Info("pg_stat_statements is readable again", "database", db)
		}
		c.stmtWarned = false
	case !c.stmtWarned && errors.Is(err, postgres.ErrNoStatements):
		c.o.Log.Warn("pg_stat_statements is not available; leaving out the statement and query-rate metrics", "database", db, "error", err)
		c.stmtWarned = true
	case !c.stmtWarned:
		c.o.Log.Warn("cannot read pg_stat_statements; leaving out the statement and query-rate metrics", "database", db, "error", err)
		c.stmtWarned = true
	}
	batch := append([]metrics.Metric{c.up(1)}, c.fastMetrics(cl, texts)...)
	now := time.Now()
	c.mu.Lock()
	c.status.Up, c.status.ServerVersion, c.status.LastSampleAt = true, cl.ServerVersion, &now
	c.status.StatementsAvailable, c.status.StatementsDatabase = available, db
	c.status.LastError = ""
	c.mu.Unlock()
	c.send(ctx, batch)
}

// SampleTables sends the slow metrics in one batch: it walks every database
// for the table sizes and dead tuples, and reads the per-database numbers. Whatever cannot be read is left out; a failed
// cluster read is reported by Sample, a failed statement read too.
func (c *Collector) SampleTables(ctx context.Context) {
	var batch []metrics.Metric
	t, err := c.o.Reader.Tables(ctx)
	switch {
	case ctx.Err() != nil:
		return
	case err != nil:
		c.o.Log.Warn("cannot walk the databases for table sizes", "error", err)
	default:
		for _, f := range t.Failed {
			c.o.Log.Warn("cannot read the tables of a database; leaving it out", "database", f.Database, "error", f.Err)
		}
		now := time.Now()
		c.mu.Lock()
		c.foundStmtDB = t.StatementsDatabase
		c.status.LastTableSampleAt, c.status.Databases, c.status.Tables = &now, len(t.Databases), len(t.Tables)
		c.mu.Unlock()
		batch = c.tableMetrics(t)
	}
	databases := 0
	if cl, err := c.o.Reader.Cluster(ctx); err == nil {
		databases = len(cl.Databases)
		batch = append(batch, c.databaseMetrics(cl)...)
	}
	if st, err := c.o.Reader.Statements(ctx, c.statementsDatabase(), nil, false); err == nil {
		batch = append(batch, c.queryMetrics(st, databases))
	}
	if ctx.Err() != nil || len(batch) == 0 {
		return
	}
	c.send(ctx, batch)
}

// SampleStatements sends the top statements. A failed read is reported by
// Sample, which reads pg_stat_statements too.
func (c *Collector) SampleStatements(ctx context.Context) {
	st, err := c.o.Reader.Statements(ctx, c.statementsDatabase(), nil, true)
	if err != nil || ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	databases := c.status.Databases
	c.mu.Unlock()
	c.send(ctx, c.statementMetrics(st, databases))
}

func (c *Collector) send(ctx context.Context, batch []metrics.Metric) {
	if c.o.Sink == nil {
		return
	}
	err := c.o.Sink.Send(ctx, batch)
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err != nil && ctx.Err() == nil:
		c.status.LastError = err.Error()
		if !c.exportWarned {
			c.o.Log.Warn("cannot send the database metrics to qits-observability", "error", err)
			c.exportWarned = true
		}
	case err == nil && c.exportWarned:
		c.o.Log.Info("sending the database metrics to qits-observability again")
		c.exportWarned = false
	}
}

func (c *Collector) up(v float64) metrics.Metric {
	m := metrics.Metric{Name: "qits.db.up", Description: "1 when the last sample reached Postgres, else 0.", Unit: "1", Kind: metrics.Gauge, Integer: true}
	m.Add(v, time.Time{})
	m.Declare(1, c.ttl(c.o.SampleInterval))
	return m
}

// gauge and sum start a metric of the fast schedule.
func gauge(name, unit, desc string, integer bool) metrics.Metric {
	return metrics.Metric{Name: name, Unit: unit, Description: desc, Kind: metrics.Gauge, Integer: integer}
}

func sum(name, unit, desc string, integer bool) metrics.Metric {
	return metrics.Metric{Name: name, Unit: unit, Description: desc, Kind: metrics.Sum, Integer: integer}
}

// runningIDs are the query ids of the running queries, without 0.
func runningIDs(running []postgres.RunningQuery) []int64 {
	var ids []int64
	for _, q := range running {
		if q.QueryID != 0 {
			ids = append(ids, q.QueryID)
		}
	}
	return ids
}

// pie declares that the landing app draws m as a pie, with one ring per
// label in levels. It sums the series per value of the first label and
// drills into the next. Every other label of m must have one value per
// series of the levels (application has one per database), or name a series
// within the last level, so the sums stay right.
func pie(m *metrics.Metric, levels string) {
	m.Metadata[metrics.ChartKey] = "pie"
	m.Metadata[metrics.ChartLevelsKey] = levels
}

// fastMetrics are the metrics of the fast schedule. texts label the running
// queries by query id; a query without a label gets "-".
func (c *Collector) fastMetrics(cl *postgres.Cluster, texts map[int64]string) []metrics.Metric {
	ttl := c.ttl(c.o.SampleInterval)
	durations := gauge("qits.db.query.duration", "s", "How long the longest running queries of a database have run.", false)
	for _, q := range cl.Running {
		id, text := "-", "-"
		if q.QueryID != 0 {
			id = strconv.FormatInt(q.QueryID, 10)
		}
		if t, ok := texts[q.QueryID]; ok && q.QueryID != 0 {
			text = t
		}
		durations.Add(q.DurationSeconds, time.Time{}, "database", q.Database, "application", c.app(q.Database), "query_id", id, "query", text)
	}
	maxConns := gauge("qits.db.connections.max", "{connection}", "The server's max_connections.", true)
	maxConns.Add(float64(cl.MaxConnections), time.Time{})

	durations.Declare(len(cl.Databases)*max(c.o.TopQueries, 1), ttl)
	maxConns.Declare(1, ttl)
	out := []metrics.Metric{durations, maxConns}

	if cl.WALSizeErr == nil {
		wal := gauge("qits.db.wal.size", "By", "Size of the WAL directory.", true)
		wal.Add(float64(cl.WALSizeBytes), time.Time{})
		wal.Declare(1, ttl)
		out = append(out, wal)
	}
	if w := cl.WAL; w != nil {
		out = append(out,
			single(sum("qits.db.wal.records", "{record}", "WAL records written.", true), float64(w.Records), w.Since, ttl),
			single(sum("qits.db.wal.fpi", "{page}", "Full page images written to the WAL.", true), float64(w.FPI), w.Since, ttl),
			single(sum("qits.db.wal.bytes", "By", "Bytes written to the WAL.", true), float64(w.Bytes), w.Since, ttl),
			single(sum("qits.db.wal.buffers_full", "{event}", "Times the WAL buffers were full.", true), float64(w.BuffersFull), w.Since, ttl),
		)
	}
	if cp := cl.Checkpoints; cp != nil {
		kinds := sum("qits.db.checkpoints", "{checkpoint}", "Checkpoints, timed or requested.", true)
		kinds.Add(float64(cp.Timed), cp.Since, "kind", "timed")
		kinds.Add(float64(cp.Requested), cp.Since, "kind", "requested")
		kinds.Declare(2, ttl)
		out = append(out, kinds,
			single(sum("qits.db.checkpoint.write_time", "ms", "Time spent writing checkpoint files.", false), cp.WriteTimeMs, cp.Since, ttl),
			single(sum("qits.db.checkpoint.sync_time", "ms", "Time spent syncing checkpoint files.", false), cp.SyncTimeMs, cp.Since, ttl),
			single(sum("qits.db.checkpoint.buffers_written", "{buffer}", "Buffers written by checkpoints.", true), float64(cp.BuffersWritten), cp.Since, ttl),
		)
	}
	return out
}

// databaseMetrics are the per-database metrics of the slow schedule. There
// is one series or more per database for each, so sending them every minute
// would fill qits-observability's store in minutes.
func (c *Collector) databaseMetrics(cl *postgres.Cluster) []metrics.Metric {
	ttl := c.ttl(c.o.TableInterval)
	n := len(cl.Databases)
	size := gauge("qits.db.database.size", "By", "Size of a database.", true)
	xact := sum("qits.db.transactions", "{transaction}", "Transactions ended, by result.", true)
	hit := gauge("qits.db.cache.hit_ratio", "1", "Share of block reads served from the buffer cache since the last sample.", false)
	tempFiles := sum("qits.db.temp.files", "{file}", "Temporary files written by queries.", true)
	tempBytes := sum("qits.db.temp.bytes", "By", "Bytes written to temporary files by queries.", true)
	deadlocks := sum("qits.db.deadlocks", "{deadlock}", "Deadlocks found.", true)
	running := gauge("qits.db.queries.running", "{query}", "Active queries.", true)
	blocked := gauge("qits.db.queries.blocked", "{query}", "Queries waiting on a lock another session holds.", true)
	conns := gauge("qits.db.connections", "{connection}", "Client sessions, by state.", true)

	counted := map[[2]string]int64{}
	for _, cn := range cl.Connections {
		counted[[2]string{cn.Database, postgres.ConnectionState(cn.State)}] += cn.Count
	}
	prev := map[string][2]int64{}
	for _, d := range cl.Databases {
		app := c.app(d.Name)
		size.Add(float64(d.SizeBytes), time.Time{}, "database", d.Name, "application", app)
		xact.Add(float64(d.XactCommit), d.Since, "database", d.Name, "application", app, "result", "commit")
		xact.Add(float64(d.XactRollback), d.Since, "database", d.Name, "application", app, "result", "rollback")
		if r, ok := hitRatio(c.prevBlocks[d.Name], d.BlksHit, d.BlksRead); ok {
			hit.Add(r, time.Time{}, "database", d.Name, "application", app)
		}
		prev[d.Name] = [2]int64{d.BlksHit, d.BlksRead}
		tempFiles.Add(float64(d.TempFiles), d.Since, "database", d.Name, "application", app)
		tempBytes.Add(float64(d.TempBytes), d.Since, "database", d.Name, "application", app)
		deadlocks.Add(float64(d.Deadlocks), d.Since, "database", d.Name, "application", app)
		running.Add(float64(cl.RunningCount[d.Name]), time.Time{}, "database", d.Name, "application", app)
		blocked.Add(float64(cl.Blocked[d.Name]), time.Time{}, "database", d.Name, "application", app)
		for _, state := range postgres.ConnectionStates {
			conns.Add(float64(counted[[2]string{d.Name, state}]), time.Time{}, "database", d.Name, "application", app, "state", state)
			delete(counted, [2]string{d.Name, state})
		}
	}
	// Sessions of databases the list left out.
	for k, v := range counted {
		conns.Add(float64(v), time.Time{}, "database", k[0], "application", c.app(k[0]), "state", k[1])
	}
	c.prevBlocks = prev

	size.Declare(n, ttl)
	xact.Declare(2*n, ttl)
	hit.Declare(n, ttl)
	tempFiles.Declare(n, ttl)
	tempBytes.Declare(n, ttl)
	deadlocks.Declare(n, ttl)
	running.Declare(n, ttl)
	blocked.Declare(n, ttl)
	conns.Declare(len(conns.Points), ttl)
	pie(&size, "database")
	pie(&deadlocks, "database")
	pie(&running, "database")
	pie(&blocked, "database")
	pie(&conns, "database,state")
	return []metrics.Metric{size, xact, hit, tempFiles, tempBytes, deadlocks, running, blocked, conns}
}

func single(m metrics.Metric, v float64, since time.Time, ttl time.Duration) metrics.Metric {
	m.Add(v, since)
	m.Declare(1, ttl)
	return m
}

// hitRatio is hits / (hits + reads) since the previous sample, or since the
// counters started when there is no previous sample or it is newer (a reset).
// No ratio when no block was read at all.
func hitRatio(prev [2]int64, hits, reads int64) (float64, bool) {
	dh, dr := hits-prev[0], reads-prev[1]
	if prev == [2]int64{} || dh < 0 || dr < 0 {
		dh, dr = hits, reads
	}
	if dh+dr == 0 {
		return 0, false
	}
	return float64(dh) / float64(dh+dr), true
}

// queryMetrics is the number of statements run per database, on the slow
// schedule.
func (c *Collector) queryMetrics(st *postgres.Statements, databases int) metrics.Metric {
	queries := sum("qits.db.queries", "{query}", "Statements run, from pg_stat_statements.", true)
	for db, calls := range st.Calls {
		queries.Add(float64(calls), st.Since, "database", db, "application", c.app(db))
	}
	queries.Declare(max(databases, len(st.Calls)), c.ttl(c.o.TableInterval))
	pie(&queries, "database")
	return queries
}

// statementMetrics are the top statements, on their own schedule: at about
// 950 bytes a point they are the most costly series. The mean time of a
// statement is not sent: it is statement.time.total / statement.calls.
// databases is the count of the last table walk; the limit also covers
// every database that has a top statement.
func (c *Collector) statementMetrics(st *postgres.Statements, databases int) []metrics.Metric {
	ttl := c.ttl(c.o.StatementInterval)
	calls := sum("qits.db.statement.calls", "{call}", "Calls of a top statement.", true)
	total := sum("qits.db.statement.time.total", "ms", "Total execution time of a top statement.", false)
	seen := map[string]bool{}
	for _, s := range st.Top {
		seen[s.Database] = true
		attrs := []string{"database", s.Database, "application", c.app(s.Database), "queryid", strconv.FormatInt(s.QueryID, 10), "query", s.Query}
		calls.Add(float64(s.Calls), st.Since, attrs...)
		total.Add(s.TotalMs, st.Since, attrs...)
	}
	limit := max(databases, len(seen), len(st.Calls)) * max(c.o.TopStatements, 1)
	calls.Declare(limit, ttl)
	total.Declare(limit, ttl)
	// Two statements can share a shortened label; the query ring then sums
	// their calls, which is still the right total for that label.
	pie(&calls, "database,query")
	return []metrics.Metric{calls, total}
}

// tableMetrics are the metrics of one table walk.
func (c *Collector) tableMetrics(t *postgres.Tables) []metrics.Metric {
	ttl := c.ttl(c.o.TableInterval)
	size := gauge("qits.db.table.size", "By", "Total size of a table: heap, indexes and TOAST.", true)
	for _, tb := range t.Tables {
		size.Add(float64(tb.Bytes), time.Time{}, "database", tb.Database, "table", tb.Name, "application", c.app(tb.Database))
	}
	size.Declare(len(t.Tables), ttl)
	pie(&size, "database,table")
	dead := gauge("qits.db.dead_tuples", "{tuple}", "Dead tuples in the tables of a database.", true)
	for _, db := range t.Databases {
		dead.Add(float64(t.DeadTuples[db]), time.Time{}, "database", db, "application", c.app(db))
	}
	dead.Declare(len(t.Databases), ttl)
	return []metrics.Metric{size, dead}
}
