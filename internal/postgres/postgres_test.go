package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-database-service/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func reader(t *testing.T, database string) *Reader {
	t.Helper()
	cfg, err := pgx.ParseConfig(testkit.MonitorDSN(t, database))
	if err != nil {
		t.Fatal(err)
	}
	return &Reader{Base: cfg, StatementTimeout: 5 * time.Second, ConnectTimeout: 5 * time.Second,
		TopQueries: 3, TopStatements: 5, LabelLength: 80}
}

// shop makes the database shop with tables in public and in a schema, a
// large object and some dead tuples. It is made once per package.
func shop(t *testing.T) {
	t.Helper()
	super := testkit.Postgres(t)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, super)
	if err != nil {
		t.Fatal(err)
	}
	var exists bool
	_ = conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'shop')").Scan(&exists)
	if !exists {
		if _, err := conn.Exec(ctx, "CREATE DATABASE shop"); err != nil {
			t.Fatal(err)
		}
	}
	conn.Close(ctx)
	if exists {
		return
	}
	testkit.Exec(t, testkit.WithUser(t, super, "postgres", "postgres", "shop"),
		"CREATE TABLE orders (id bigint PRIMARY KEY, note text)",
		"INSERT INTO orders SELECT g, repeat('x', 200) FROM generate_series(1, 2000) g",
		"DELETE FROM orders WHERE id <= 500",
		"CREATE SCHEMA billing",
		"CREATE TABLE billing.invoices (id bigint)",
		"CREATE MATERIALIZED VIEW order_count AS SELECT count(*) FROM orders",
		"SELECT lo_from_bytea(0, decode(repeat('ab', 4096), 'hex'))",
		"ANALYZE",
	)
	// The statistics collector publishes n_dead_tup a moment later.
	testkit.Exec(t, testkit.WithUser(t, super, "postgres", "postgres", "shop"), "SELECT pg_stat_force_next_flush()")
}

func TestTablesWalksEveryDatabase(t *testing.T) {
	shop(t)
	r := reader(t, "postgres")
	tables, err := r.Tables(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(tables.Failed) != 0 {
		t.Fatalf("failed: %+v", tables.Failed)
	}
	if !contains(tables.Databases, "postgres") || !contains(tables.Databases, "shop") || contains(tables.Databases, "template1") {
		t.Fatalf("databases = %v", tables.Databases)
	}
	sizes := map[string]int64{}
	for _, tb := range tables.Tables {
		sizes[tb.Database+"/"+tb.Name] = tb.Bytes
	}
	for _, name := range []string{"shop/orders", "shop/billing.invoices", "shop/order_count", "shop/pg_largeobject"} {
		if _, ok := sizes[name]; !ok {
			t.Errorf("no size for %s in %v", name, sizes)
		}
	}
	if sizes["shop/orders"] < 100_000 {
		t.Errorf("orders is %d bytes, which leaves out the heap or the index", sizes["shop/orders"])
	}
	if _, ok := sizes["postgres/pg_largeobject"]; ok {
		t.Error("an empty pg_largeobject is reported")
	}
	for name := range sizes {
		if strings.Contains(name, "pg_catalog") || strings.Contains(name, "information_schema") || strings.Contains(name, "pg_toast") {
			t.Errorf("a system table is reported: %s", name)
		}
	}
	if tables.StatementsDatabase != "postgres" {
		t.Errorf("statements database = %q", tables.StatementsDatabase)
	}
	if _, ok := tables.DeadTuples["shop"]; !ok {
		t.Errorf("dead tuples = %v", tables.DeadTuples)
	}
}

func TestTablesSkipsADatabaseItCannotRead(t *testing.T) {
	shop(t)
	super := testkit.Postgres(t)
	testkit.Exec(t, super, `DO $$ BEGIN
		IF NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'locked') THEN
			PERFORM 1; END IF; END $$`)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, super)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, _ = conn.Exec(ctx, "CREATE DATABASE locked")
	testkit.Exec(t, super, "REVOKE CONNECT ON DATABASE locked FROM PUBLIC")
	defer testkit.Exec(t, super, "GRANT CONNECT ON DATABASE locked TO PUBLIC")

	tables, err := reader(t, "postgres").Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tables.Failed) != 1 || tables.Failed[0].Database != "locked" || contains(tables.Databases, "locked") {
		t.Fatalf("failed = %+v databases = %v", tables.Failed, tables.Databases)
	}
	if !contains(tables.Databases, "shop") {
		t.Fatal("one failure stopped the walk")
	}
}

func TestClusterAsMonitor(t *testing.T) {
	shop(t)
	super := testkit.Postgres(t)
	ctx := context.Background()

	// A session holds a lock; a second waits on it, a third sleeps.
	holder, err := pgx.Connect(ctx, testkit.WithUser(t, super, "postgres", "postgres", "shop"))
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close(ctx)
	tx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "LOCK TABLE orders IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	waiter, err := pgx.Connect(ctx, testkit.WithUser(t, super, "postgres", "postgres", "shop"))
	if err != nil {
		t.Fatal(err)
	}
	defer waiter.Close(ctx)
	waitCtx, stopWait := context.WithCancel(ctx)
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		_, _ = waiter.Exec(waitCtx, "SELECT count(*) FROM orders WHERE id > 1000")
	}()
	defer func() { stopWait(); <-waited }()
	// A third session sleeps: it is past parsing, so it has a query id. The
	// blocked one waits inside parsing and has none yet.
	sleeper, err := pgx.Connect(ctx, testkit.WithUser(t, super, "postgres", "postgres", "shop"))
	if err != nil {
		t.Fatal(err)
	}
	defer sleeper.Close(ctx)
	sleepCtx, stopSleep := context.WithCancel(ctx)
	slept := make(chan struct{})
	go func() {
		defer close(slept)
		_, _ = sleeper.Exec(sleepCtx, "SELECT pg_sleep(5)")
	}()
	defer func() { stopSleep(); <-slept }()

	r := reader(t, "postgres")
	var c *Cluster
	deadline := time.Now().Add(10 * time.Second)
	for {
		if c, err = r.Cluster(ctx); err != nil {
			t.Fatal(err)
		}
		if c.Blocked["shop"] >= 1 && c.RunningCount["shop"] >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if c.Blocked["shop"] != 1 {
		t.Fatalf("blocked = %v", c.Blocked)
	}
	if c.RunningCount["shop"] < 1 {
		t.Errorf("running = %v", c.RunningCount)
	}
	found := false
	for _, q := range c.Running {
		if q.Database == "shop" && q.QueryID != 0 && q.DurationSeconds >= 0 {
			found = true
		}
	}
	if !found {
		t.Errorf("running queries = %+v", c.Running)
	}
	if c.ServerVersionNum < 170000 || c.MaxConnections <= 0 || c.Started.IsZero() || c.ServerVersion == "" {
		t.Errorf("settings = %d %q %d %v", c.ServerVersionNum, c.ServerVersion, c.MaxConnections, c.Started)
	}
	if c.WALSizeErr != nil || c.WALSizeBytes <= 0 {
		t.Errorf("pg_monitor cannot size the WAL: %d %v", c.WALSizeBytes, c.WALSizeErr)
	}
	if c.WAL == nil || c.WAL.Bytes <= 0 || c.WAL.Since.IsZero() {
		t.Errorf("wal = %+v", c.WAL)
	}
	if c.Checkpoints == nil || c.Checkpoints.Since.IsZero() {
		t.Errorf("checkpoints = %+v", c.Checkpoints)
	}
	var shopStats *DatabaseStats
	for i := range c.Databases {
		if c.Databases[i].Name == "shop" {
			shopStats = &c.Databases[i]
		}
		if c.Databases[i].Name == "template0" || c.Databases[i].Name == "template1" {
			t.Error("a template database is reported")
		}
	}
	if shopStats == nil || shopStats.SizeBytes <= 0 || shopStats.XactCommit <= 0 || shopStats.Since.IsZero() {
		t.Fatalf("shop stats = %+v", shopStats)
	}
	states := map[string]int64{}
	for _, cn := range c.Connections {
		if cn.Database == "shop" {
			states[cn.State] += cn.Count
		}
	}
	if states["active"] < 1 || states["idle in transaction"] < 1 {
		t.Errorf("connections = %v", c.Connections)
	}
}

func TestStatementsAsMonitor(t *testing.T) {
	shop(t)
	super := testkit.Postgres(t)
	shopDSN := testkit.WithUser(t, super, "postgres", "postgres", "shop")
	// Only the statements below count: what other tests ran before is gone,
	// so the ranking cannot push them out.
	testkit.Exec(t, super, "SELECT pg_stat_statements_reset()")
	for range 5 {
		testkit.Exec(t, shopDSN, "SELECT count(*) FROM orders WHERE note LIKE 'x%'")
	}
	s, err := reader(t, "postgres").Statements(context.Background(), "postgres", nil)
	if err != nil {
		t.Fatal(err)
	}
	if s.Calls["shop"] < 5 || s.Since.IsZero() {
		t.Fatalf("calls = %v since = %v", s.Calls, s.Since)
	}
	perDB := map[string]int{}
	found := false
	for _, st := range s.Top {
		perDB[st.Database]++
		if st.Database == "shop" && strings.HasPrefix(st.Query, "SELECT count(*) FROM orders WHERE note LIKE $1") {
			found = st.Calls >= 5 && st.TotalMs >= 0 && st.MeanMs >= 0 && st.QueryID != 0
		}
		if len([]rune(st.Query)) > 80 {
			t.Errorf("label longer than 80: %q", st.Query)
		}
	}
	if !found {
		t.Errorf("top statements = %+v", s.Top)
	}
	var likeID int64
	for _, st := range s.Top {
		if st.Database == "shop" && strings.Contains(st.Query, "LIKE") {
			likeID = st.QueryID
		}
	}
	// The labels of running query ids come from pg_stat_statements' own
	// normalised text; an unknown id gets none.
	s, err = reader(t, "postgres").Statements(context.Background(), "postgres", []int64{likeID, 12345})
	if err != nil {
		t.Fatal(err)
	}
	if text := s.Texts[likeID]; !strings.Contains(text, "LIKE $1") || strings.Contains(text, "x%") {
		t.Errorf("text of %d = %q", likeID, text)
	}
	if _, ok := s.Texts[12345]; ok || len(s.Texts) != 1 {
		t.Errorf("texts = %v", s.Texts)
	}
	for db, n := range perDB {
		if n > 10 {
			t.Errorf("%s has %d statements, more than 2×5", db, n)
		}
	}
}

func TestStatementsMissingExtension(t *testing.T) {
	shop(t)
	_, err := reader(t, "postgres").Statements(context.Background(), "shop", nil)
	if !errors.Is(err, ErrNoStatements) {
		t.Fatalf("err = %v", err)
	}
}

func TestStatementsErr(t *testing.T) {
	if err := statementsErr(errors.New("boom")); errors.Is(err, ErrNoStatements) || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v", err)
	}
}

func TestUnreachable(t *testing.T) {
	cfg, err := pgx.ParseConfig("postgres://u:p@127.0.0.1:1/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	r := &Reader{Base: cfg, ConnectTimeout: time.Second}
	ctx := context.Background()
	if _, err := r.Cluster(ctx); err == nil {
		t.Error("Cluster: no error")
	}
	if _, err := r.Tables(ctx); err == nil {
		t.Error("Tables: no error")
	}
	if _, err := r.Statements(ctx, "postgres", nil); err == nil || errors.Is(err, ErrNoStatements) {
		t.Errorf("Statements: %v", err)
	}
}

func TestStatementTimeoutApplies(t *testing.T) {
	r := reader(t, "postgres")
	r.StatementTimeout = 100 * time.Millisecond
	conn, err := r.Connect(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer closeConn(conn)
	if _, err := conn.Exec(context.Background(), "SELECT pg_sleep(2)"); err == nil || !strings.Contains(err.Error(), "statement timeout") {
		t.Fatalf("err = %v", err)
	}
	if _, err := conn.Exec(context.Background(), "CREATE TABLE nope (id int)"); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("a monitoring session may write: %v", err)
	}
}

func TestConfigFromPrefix(t *testing.T) {
	t.Setenv("QITS_RESOURCE_MONITOR_URL", "jdbc:postgresql://db.internal:5432/postgres")
	t.Setenv("QITS_RESOURCE_MONITOR_USERNAME", "mon")
	t.Setenv("QITS_RESOURCE_MONITOR_PASSWORD", "pw")
	cfg, err := ConfigFromPrefix("QITS_RESOURCE_MONITOR")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "db.internal" || cfg.Database != "postgres" || cfg.User != "mon" || cfg.Password != "pw" {
		t.Fatalf("cfg = %s@%s/%s", cfg.User, cfg.Host, cfg.Database)
	}
	if (&Reader{Base: cfg}).Primary() != "postgres" {
		t.Fatal("primary")
	}
	if _, err := ConfigFromPrefix("QITS_RESOURCE_NOPE"); err == nil {
		t.Fatal("no error for a missing URL")
	}
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
