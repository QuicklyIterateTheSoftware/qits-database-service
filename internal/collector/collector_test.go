package collector

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-database-service/internal/postgres"
)

type fakeReader struct {
	mu         sync.Mutex
	cluster    *postgres.Cluster
	clusterErr error
	stmts      *postgres.Statements
	stmtErr    error
	stmtDBs    []string
	ids        []int64
	tables     *postgres.Tables
	tablesErr  error
	calls      int
}

func (f *fakeReader) Primary() string { return "postgres" }
func (f *fakeReader) Cluster(context.Context) (*postgres.Cluster, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.cluster, f.clusterErr
}
func (f *fakeReader) Statements(_ context.Context, db string, ids []int64) (*postgres.Statements, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stmtDBs = append(f.stmtDBs, db)
	f.ids = ids
	return f.stmts, f.stmtErr
}
func (f *fakeReader) Tables(context.Context) (*postgres.Tables, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tables, f.tablesErr
}

type fakeOwners struct{ ok bool }

func (f fakeOwners) Application(db string) string {
	if db == "shop" {
		return "qits-shop"
	}
	return "-"
}
func (f fakeOwners) Available() bool { return f.ok }

type fakeSink struct {
	mu      sync.Mutex
	batches [][]metrics.Metric
	err     error
}

func (f *fakeSink) Send(_ context.Context, b []metrics.Metric) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, b)
	return f.err
}

func (f *fakeSink) last() map[string]metrics.Metric {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]metrics.Metric{}
	for _, m := range f.batches[len(f.batches)-1] {
		out[m.Name] = m
	}
	return out
}

func logger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

var since = time.Unix(1000, 0)

func cluster() *postgres.Cluster {
	return &postgres.Cluster{
		ServerVersionNum: 180004, ServerVersion: "18.4", MaxConnections: 100, Started: since,
		Databases: []postgres.DatabaseStats{
			{Name: "postgres", SizeBytes: 100, XactCommit: 10, XactRollback: 1, BlksHit: 90, BlksRead: 10, Since: since},
			{Name: "shop", SizeBytes: 200, XactCommit: 20, TempFiles: 2, TempBytes: 4096, Deadlocks: 1, Since: since},
		},
		Connections: []postgres.Connections{
			{Database: "shop", State: "active", Count: 2},
			{Database: "shop", State: "idle", Count: 3},
			{Database: "shop", State: "starting", Count: 1},
		},
		Running: []postgres.RunningQuery{
			{Database: "shop", QueryID: 77, DurationSeconds: 4.5},
			{Database: "shop", QueryID: 78, DurationSeconds: 2},
			{Database: "shop", DurationSeconds: 1},
		},
		RunningCount: map[string]int64{"shop": 2},
		Blocked:      map[string]int64{"shop": 1},
		WALSizeBytes: 16 << 20,
		WAL:          &postgres.WALStats{Records: 5, FPI: 1, Bytes: 999, BuffersFull: 0, Since: since},
		Checkpoints:  &postgres.CheckpointStats{Timed: 3, Requested: 1, WriteTimeMs: 1.5, SyncTimeMs: 0.5, BuffersWritten: 7, Since: since},
	}
}

func statements() *postgres.Statements {
	return &postgres.Statements{
		Calls: map[string]int64{"shop": 50, "postgres": 5},
		Top:   []postgres.Statement{{Database: "shop", QueryID: -42, Query: "SELECT $1", Calls: 50, TotalMs: 100, MeanMs: 2}},
		Since: since,
		Texts: map[int64]string{77: "SELECT pg_sleep($1)"},
	}
}

func newCollector(r Reader, s Sink, log *slog.Logger) *Collector {
	return New(Options{Reader: r, Owners: fakeOwners{ok: true}, Sink: s, Log: log,
		SampleInterval: 30 * time.Second, TableInterval: 5 * time.Minute, TopQueries: 5, TopStatements: 10})
}

func point(t *testing.T, m metrics.Metric, kv ...string) metrics.Point {
	t.Helper()
	for _, p := range m.Points {
		match := true
		for i := 0; i+1 < len(kv); i += 2 {
			if p.Attrs[kv[i]] != kv[i+1] {
				match = false
			}
		}
		if match {
			return p
		}
	}
	t.Fatalf("%s has no point %v in %+v", m.Name, kv, m.Points)
	return metrics.Point{}
}

func TestSampleSendsClusterMetrics(t *testing.T) {
	r := &fakeReader{cluster: cluster(), stmts: statements()}
	sink := &fakeSink{}
	c := newCollector(r, sink, nil)
	c.Sample(context.Background())
	got := sink.last()

	if v := point(t, got["qits.db.up"]).Value; v != 1 {
		t.Errorf("up = %v", v)
	}
	if p := point(t, got["qits.db.database.size"], "database", "shop"); p.Value != 200 || p.Attrs["application"] != "qits-shop" {
		t.Errorf("shop size = %+v", p)
	}
	if p := point(t, got["qits.db.database.size"], "database", "postgres"); p.Attrs["application"] != "-" {
		t.Errorf("postgres application = %+v", p)
	}
	if p := point(t, got["qits.db.transactions"], "database", "shop", "result", "commit"); p.Value != 20 || !p.Start.Equal(since) {
		t.Errorf("commits = %+v", p)
	}
	if got["qits.db.transactions"].Kind != metrics.Sum {
		t.Error("transactions is no sum")
	}
	if p := point(t, got["qits.db.cache.hit_ratio"], "database", "postgres"); p.Value != 0.9 {
		t.Errorf("hit ratio = %v", p.Value)
	}
	if len(got["qits.db.cache.hit_ratio"].Points) != 1 {
		t.Error("a database without block reads has a hit ratio")
	}
	conns := got["qits.db.connections"]
	if len(conns.Points) != 2*len(postgres.ConnectionStates)+1 {
		t.Errorf("connections has %d points", len(conns.Points))
	}
	if point(t, conns, "database", "shop", "state", "idle").Value != 3 || point(t, conns, "database", "postgres", "state", "active").Value != 0 ||
		point(t, conns, "database", "shop", "state", "starting").Value != 1 {
		t.Errorf("connections = %+v", conns.Points)
	}
	if point(t, got["qits.db.connections.max"]).Value != 100 {
		t.Error("max connections")
	}
	if point(t, got["qits.db.queries.blocked"], "database", "shop").Value != 1 || point(t, got["qits.db.queries.running"], "database", "shop").Value != 2 {
		t.Error("running or blocked")
	}
	if p := point(t, got["qits.db.query.duration"], "query_id", "77"); p.Value != 4.5 || p.Attrs["query"] != "SELECT pg_sleep($1)" || p.Attrs["database"] != "shop" {
		t.Errorf("duration = %+v", p)
	}
	if p := point(t, got["qits.db.query.duration"], "query_id", "78"); p.Attrs["query"] != "-" {
		t.Errorf("a query id without text = %+v", p)
	}
	if p := point(t, got["qits.db.query.duration"], "query_id", "-"); p.Attrs["query"] != "-" || p.Value != 1 {
		t.Errorf("a query without id = %+v", p)
	}
	if len(r.ids) != 2 || r.ids[0] != 77 || r.ids[1] != 78 {
		t.Errorf("asked texts for %v", r.ids)
	}
	if point(t, got["qits.db.wal.size"]).Value != 16<<20 || point(t, got["qits.db.wal.bytes"]).Value != 999 {
		t.Error("wal")
	}
	if point(t, got["qits.db.checkpoints"], "kind", "requested").Value != 1 || point(t, got["qits.db.checkpoint.write_time"]).Value != 1.5 {
		t.Error("checkpoints")
	}
	if point(t, got["qits.db.temp.bytes"], "database", "shop").Value != 4096 || point(t, got["qits.db.deadlocks"], "database", "shop").Value != 1 {
		t.Error("temp or deadlocks")
	}
	if point(t, got["qits.db.queries"], "database", "shop").Value != 50 {
		t.Error("queries")
	}
	st := point(t, got["qits.db.statement.time.mean"], "queryid", "-42")
	if st.Value != 2 || st.Attrs["query"] != "SELECT $1" || st.Attrs["application"] != "qits-shop" {
		t.Errorf("statement = %+v", st)
	}
	// Every metric declares a positive limit and a TTL of three samples.
	for name, m := range got {
		if m.Metadata[metrics.SeriesTTLKey] != "1m30s" || m.Metadata[metrics.SeriesLimitKey] == "" || m.Metadata[metrics.SeriesLimitKey] == "0" {
			t.Errorf("%s declares %v", name, m.Metadata)
		}
	}
	if got["qits.db.query.duration"].Metadata[metrics.SeriesLimitKey] != "10" || got["qits.db.statement.calls"].Metadata[metrics.SeriesLimitKey] != "40" {
		t.Errorf("limits: %v %v", got["qits.db.query.duration"].Metadata, got["qits.db.statement.calls"].Metadata)
	}
	s := c.Status()
	if !s.Up || s.ServerVersion != "18.4" || s.LastSampleAt == nil || !s.StatementsAvailable || s.StatementsDatabase != "postgres" || !s.OwnersAvailable || s.LastError != "" {
		t.Errorf("status = %+v", s)
	}
}

func TestHitRatioUsesTheDelta(t *testing.T) {
	if r, ok := hitRatio([2]int64{}, 90, 10); !ok || r != 0.9 {
		t.Fatal(r, ok)
	}
	if r, ok := hitRatio([2]int64{90, 10}, 100, 20); !ok || r != 0.5 {
		t.Fatal(r, ok)
	}
	if r, ok := hitRatio([2]int64{900, 100}, 9, 1); !ok || r != 0.9 {
		t.Fatal("a reset is not handled", r, ok)
	}
	if _, ok := hitRatio([2]int64{90, 10}, 90, 10); ok {
		t.Fatal("a ratio of nothing")
	}
	r := &fakeReader{cluster: cluster(), stmts: statements()}
	sink := &fakeSink{}
	c := newCollector(r, sink, nil)
	c.Sample(context.Background())
	next := cluster()
	next.Databases[0].BlksHit, next.Databases[0].BlksRead = 100, 20
	r.cluster = next
	c.Sample(context.Background())
	if v := point(t, sink.last()["qits.db.cache.hit_ratio"], "database", "postgres").Value; v != 0.5 {
		t.Fatalf("second ratio = %v", v)
	}
}

func TestSampleReportsDownAndRecovers(t *testing.T) {
	log, buf := logger()
	r := &fakeReader{clusterErr: errors.New("connection refused")}
	sink := &fakeSink{}
	c := newCollector(r, sink, log)
	c.Sample(context.Background())
	c.Sample(context.Background())
	got := sink.last()
	if len(got) != 1 || point(t, got["qits.db.up"]).Value != 0 {
		t.Fatalf("down batch = %v", got)
	}
	if strings.Count(buf.String(), "cannot read Postgres") != 1 {
		t.Errorf("warned %d times", strings.Count(buf.String(), "cannot read Postgres"))
	}
	s := c.Status()
	if s.Up || !strings.Contains(s.LastError, "refused") {
		t.Errorf("status = %+v", s)
	}
	r.clusterErr, r.cluster, r.stmts = nil, cluster(), statements()
	c.Sample(context.Background())
	if point(t, sink.last()["qits.db.up"]).Value != 1 || !c.Status().Up || c.Status().LastError != "" {
		t.Fatal("no recovery")
	}
}

func TestSampleWithoutStatements(t *testing.T) {
	log, buf := logger()
	r := &fakeReader{cluster: cluster(), stmtErr: postgres.ErrNoStatements}
	sink := &fakeSink{}
	c := newCollector(r, sink, log)
	c.Sample(context.Background())
	c.Sample(context.Background())
	got := sink.last()
	if _, ok := got["qits.db.statement.calls"]; ok {
		t.Error("statement metrics without pg_stat_statements")
	}
	if _, ok := got["qits.db.up"]; !ok {
		t.Error("the other metrics went missing")
	}
	if p := point(t, got["qits.db.query.duration"], "query_id", "77"); p.Attrs["query"] != "-" {
		t.Errorf("a label without pg_stat_statements: %+v", p)
	}
	if strings.Count(buf.String(), "not available; leaving out") != 1 {
		t.Errorf("log = %s", buf.String())
	}
	if c.Status().StatementsAvailable {
		t.Error("status says available")
	}
	r.stmtErr = errors.New("permission denied")
	c.stmtWarned = false
	c.Sample(context.Background())
	if !strings.Contains(buf.String(), "cannot read pg_stat_statements") {
		t.Errorf("log = %s", buf.String())
	}
	r.stmtErr, r.stmts = nil, statements()
	c.Sample(context.Background())
	if !strings.Contains(buf.String(), "readable again") || !c.Status().StatementsAvailable {
		t.Errorf("log = %s", buf.String())
	}
}

func TestStatementsDatabaseChoice(t *testing.T) {
	r := &fakeReader{cluster: cluster(), stmts: statements(), tables: &postgres.Tables{StatementsDatabase: "found"}}
	c := newCollector(r, &fakeSink{}, nil)
	c.Sample(context.Background())
	c.SampleTables(context.Background())
	c.Sample(context.Background())
	c.o.StatementsDatabase = "configured"
	c.Sample(context.Background())
	if strings.Join(r.stmtDBs, ",") != "postgres,found,configured" {
		t.Fatalf("statement databases = %v", r.stmtDBs)
	}
}

func TestSampleTablesDeclaresThePie(t *testing.T) {
	log, buf := logger()
	r := &fakeReader{tables: &postgres.Tables{
		Databases: []string{"postgres", "shop"},
		Tables: []postgres.Table{
			{Database: "shop", Name: "orders", Bytes: 8192},
			{Database: "shop", Name: "billing.invoices", Bytes: 0},
			{Database: "shop", Name: "pg_largeobject", Bytes: 16384},
		},
		DeadTuples: map[string]int64{"shop": 500},
		Failed:     []postgres.DatabaseError{{Database: "locked", Err: errors.New("no connect")}},
	}}
	sink := &fakeSink{}
	c := newCollector(r, sink, log)
	c.SampleTables(context.Background())
	got := sink.last()
	size := got["qits.db.table.size"]
	want := map[string]string{"qits.series-limit": "3", "qits.series-ttl": "15m", "qits.chart": "pie", "qits.chart.levels": "database,table"}
	for k, v := range want {
		if size.Metadata[k] != v {
			t.Errorf("%s = %q, want %q", k, size.Metadata[k], v)
		}
	}
	if p := point(t, size, "table", "pg_largeobject"); p.Value != 16384 || p.Attrs["database"] != "shop" || p.Attrs["application"] != "qits-shop" {
		t.Errorf("pg_largeobject = %+v", p)
	}
	if point(t, got["qits.db.dead_tuples"], "database", "shop").Value != 500 || point(t, got["qits.db.dead_tuples"], "database", "postgres").Value != 0 {
		t.Error("dead tuples")
	}
	if !strings.Contains(buf.String(), "locked") {
		t.Error("the skipped database is not logged")
	}
	s := c.Status()
	if s.Tables != 3 || s.Databases != 2 || s.LastTableSampleAt == nil {
		t.Errorf("status = %+v", s)
	}
	// A failed walk sends nothing and keeps the status.
	r.tables, r.tablesErr = nil, errors.New("down")
	c.SampleTables(context.Background())
	if len(sink.batches) != 1 || c.Status().Tables != 3 {
		t.Fatal("a failed walk changed something")
	}
}

func TestSendFailuresAreReportedOnce(t *testing.T) {
	log, buf := logger()
	sink := &fakeSink{err: errors.New("observability 503")}
	c := newCollector(&fakeReader{cluster: cluster(), stmts: statements()}, sink, log)
	c.Sample(context.Background())
	c.Sample(context.Background())
	if strings.Count(buf.String(), "cannot send") != 1 || !strings.Contains(c.Status().LastError, "503") {
		t.Fatalf("log = %s status = %+v", buf.String(), c.Status())
	}
	sink.err = nil
	c.Sample(context.Background())
	if !strings.Contains(buf.String(), "again") || c.Status().LastError != "" {
		t.Fatalf("log = %s", buf.String())
	}
}

func TestNoSinkAndNoOwners(t *testing.T) {
	c := New(Options{Reader: &fakeReader{cluster: cluster(), stmts: statements()}})
	c.Sample(context.Background())
	if c.o.SampleInterval != 30*time.Second || c.o.TableInterval != 5*time.Minute {
		t.Fatal("defaults")
	}
	if c.app("x") != "-" || c.Status().OwnersAvailable {
		t.Fatal("owner without owners")
	}
	c.SetStatus(Status{Tables: 7})
	if c.Status().Tables != 7 {
		t.Fatal("SetStatus")
	}
}

func TestCancelledSampleStaysQuiet(t *testing.T) {
	log, buf := logger()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sink := &fakeSink{}
	c := newCollector(&fakeReader{clusterErr: context.Canceled, tablesErr: context.Canceled}, sink, log)
	c.Sample(ctx)
	c.SampleTables(ctx)
	if buf.Len() != 0 || len(sink.batches) != 0 {
		t.Fatalf("log = %q batches = %d", buf.String(), len(sink.batches))
	}
}

func TestRunSamplesUntilCancelled(t *testing.T) {
	r := &fakeReader{cluster: cluster(), stmts: statements(), tables: &postgres.Tables{}}
	c := New(Options{Reader: r, Sink: &fakeSink{}, SampleInterval: 5 * time.Millisecond, TableInterval: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		n := r.calls
		r.mu.Unlock()
		if n >= 3 || time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	<-done
	if r.calls < 3 {
		t.Fatalf("calls = %d", r.calls)
	}
}
