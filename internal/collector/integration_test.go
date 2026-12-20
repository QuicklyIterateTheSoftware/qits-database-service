package collector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-database-service/internal/otlpsend"
	"qits.wohlben.eu/qits-database-service/internal/postgres"
	"qits.wohlben.eu/qits-database-service/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

// receiver is a stand-in qits-observability that keeps every metric it gets.
type receiver struct {
	mu      sync.Mutex
	metrics map[string]*metricspb.Metric
}

func (r *receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, _ := io.ReadAll(req.Body)
	var in colmetricspb.ExportMetricsServiceRequest
	if req.URL.Path != "/v1/metrics" || req.Header.Get("Content-Type") != "application/x-protobuf" || proto.Unmarshal(body, &in) != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rm := range in.ResourceMetrics {
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				r.metrics[m.Name] = m
			}
		}
	}
}

func (r *receiver) get(name string) *metricspb.Metric {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.metrics[name]
}

func attrs(dp *metricspb.NumberDataPoint) map[string]string {
	out := map[string]string{}
	for _, kv := range dp.Attributes {
		out[kv.Key] = kv.Value.GetStringValue()
	}
	return out
}

func TestEndToEndAgainstPostgres(t *testing.T) {
	super := testkit.Postgres(t)
	testkit.Exec(t, super,
		"DROP DATABASE IF EXISTS e2e",
		"CREATE DATABASE e2e",
	)
	e2e := testkit.WithUser(t, super, "postgres", "postgres", "e2e")
	testkit.Exec(t, e2e,
		"CREATE TABLE items (id int PRIMARY KEY, name text)",
		"INSERT INTO items SELECT g, 'n' FROM generate_series(1, 100) g",
		"SELECT count(*) FROM items",
	)

	// pg_stat_statements has seen a role made with a password (the test
	// cluster drops utility statements, so it may not), and two queries that
	// pg_stat_statements knows run while the sample is taken: one naming a
	// password, one holding a literal value.
	ctx := context.Background()
	testkit.Exec(t, super, "DROP ROLE IF EXISTS leaky", "CREATE ROLE leaky LOGIN PASSWORD 'hunter2-secret'")
	// Aliases do not change a query id, so the two differ in their columns.
	const secretQuery = `SELECT pg_sleep(%s) AS "password", 'hunter2-secret', 1`
	const literalQuery = `SELECT pg_sleep(%s), 'literal-value-42'`
	// The warm-up runs give pg_stat_statements the texts. An integer, as in
	// the runs below: a constant of another type gives another query id.
	testkit.Exec(t, e2e, fmt.Sprintf(secretQuery, "0"), fmt.Sprintf(literalQuery, "0"))
	for _, q := range []string{secretQuery, literalQuery} {
		conn, err := pgx.Connect(ctx, e2e)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		runCtx, stop := context.WithCancel(ctx)
		ran := make(chan struct{})
		go func() {
			defer close(ran)
			_, _ = conn.Exec(runCtx, fmt.Sprintf(q, "5"))
		}()
		defer func() { stop(); <-ran }()
	}
	testkit.Exec(t, super, "SELECT pg_sleep(0.3)")

	cfg, err := pgx.ParseConfig(testkit.MonitorDSN(t, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	reader := &postgres.Reader{Base: cfg, StatementTimeout: 5 * time.Second, ConnectTimeout: 5 * time.Second, TopQueries: 5, TopStatements: 10, LabelLength: 120}
	rec := &receiver{metrics: map[string]*metricspb.Metric{}}
	srv := httptest.NewServer(rec)
	defer srv.Close()
	sender, err := otlpsend.New(ctx, otlpsend.Options{Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	c := New(Options{Reader: reader, Sink: sender, SampleInterval: 30 * time.Second, TableInterval: 2 * time.Minute, TopQueries: 5, TopStatements: 10})
	c.SampleTables(ctx)
	c.SampleStatements(ctx)
	c.Sample(ctx)

	size := rec.get("qits.db.table.size")
	if size == nil {
		t.Fatal("no qits.db.table.size")
	}
	md := map[string]string{}
	for _, kv := range size.Metadata {
		md[kv.Key] = kv.Value.GetStringValue()
	}
	points := size.GetGauge().DataPoints
	if md["qits.series-ttl"] != "6m" || md["qits.chart"] != "pie" || md["qits.chart.levels"] != "database,table" ||
		md["qits.series-limit"] == "" || md["qits.series-limit"] != strconv.Itoa(len(points)) {
		t.Fatalf("metadata = %v with %d points", md, len(points))
	}
	found := false
	for _, dp := range points {
		a := attrs(dp)
		if a["database"] == "e2e" && a["table"] == "items" && a["application"] == "-" && dp.GetAsInt() > 0 {
			found = true
		}
	}
	if !found {
		t.Error("no size for e2e/items")
	}
	if up := rec.get("qits.db.up").GetGauge().DataPoints[0].GetAsInt(); up != 1 {
		t.Errorf("up = %d", up)
	}
	for _, name := range []string{"qits.db.database.size", "qits.db.wal.size", "qits.db.connections", "qits.db.transactions",
		"qits.db.queries", "qits.db.statement.calls", "qits.db.statement.time.total", "qits.db.checkpoints", "qits.db.dead_tuples"} {
		if m := rec.get(name); m == nil {
			t.Errorf("no %s", name)
		}
	}
	// The running query with a literal is labelled with pg_stat_statements'
	// text, the one naming a password with "-".
	var labels []string
	for _, dp := range rec.get("qits.db.query.duration").GetGauge().DataPoints {
		if a := attrs(dp); a["database"] == "e2e" {
			labels = append(labels, a["query"])
		}
	}
	if !slices.Contains(labels, "SELECT pg_sleep($1), $2") || !slices.Contains(labels, "-") {
		t.Errorf("running query labels of e2e = %q", labels)
	}
	rec.mu.Lock()
	for name, m := range rec.metrics {
		var dps []*metricspb.NumberDataPoint
		if g := m.GetGauge(); g != nil {
			dps = g.DataPoints
		} else {
			dps = m.GetSum().DataPoints
		}
		for _, dp := range dps {
			for _, v := range attrs(dp) {
				if strings.Contains(v, "hunter2") || strings.Contains(strings.ToLower(v), "password") {
					t.Errorf("%s exports a credential: %q", name, v)
				}
				if strings.Contains(v, "literal-value") || strings.Contains(v, "'") {
					t.Errorf("%s exports a literal value: %q", name, v)
				}
			}
		}
	}
	rec.mu.Unlock()
}

func TestEndToEndPostgresDown(t *testing.T) {
	cfg, err := pgx.ParseConfig("postgres://u:p@127.0.0.1:1/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	rec := &receiver{metrics: map[string]*metricspb.Metric{}}
	srv := httptest.NewServer(rec)
	defer srv.Close()
	sender, err := otlpsend.New(context.Background(), otlpsend.Options{Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	c := New(Options{Reader: &postgres.Reader{Base: cfg, ConnectTimeout: time.Second}, Sink: sender})
	c.Sample(context.Background())
	if up := rec.get("qits.db.up"); up == nil || up.GetGauge().DataPoints[0].GetAsInt() != 0 {
		t.Fatalf("up = %v", up)
	}
	if c.Status().Up {
		t.Fatal("status up")
	}
}
