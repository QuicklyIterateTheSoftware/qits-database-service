package collector

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/budget"
	"qits.wohlben.eu/qits-database-service/internal/config"
	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-database-service/internal/postgres"
)

// The live estate on 2026-12-20: 43 databases and their applications.
var liveDatabases = map[string]string{
	"postgres": "-", "qits_artifacts_goservice": "qits-artifacts-goservice", "qits_artifacts_goservice_eventstream": "qits-artifacts-goservice",
	"qits_certificates": "qits-certificates", "qits_certificates_eventstream": "qits-certificates",
	"qits_certificates_goservice": "qits-certificates-goservice", "qits_certificates_goservice_eventstream": "qits-certificates-goservice",
	"qits_ci": "qits-ci", "qits_ci_eventstream": "qits-ci", "qits_containers": "qits-containers", "qits_containers_eventstream": "qits-containers",
	"qits_deployments": "qits-deployments-goservice", "qits_deployments_eventstream": "qits-deployments",
	"qits_deployments_go_eventstream": "qits-deployments-goservice", "qits_dns": "qits-dns", "qits_dns_eventstream": "qits-dns",
	"qits_egress_goservice": "qits-egress-goservice", "qits_epics": "qits-projects", "qits_events_goservice": "qits-events-goservice",
	"qits_githost_goservice": "qits-githost-goservice", "qits_githost_goservice_eventstream": "qits-githost-goservice",
	"qits_idp_goservice": "qits-idp-goservice", "qits_idp_goservice_eventstream": "qits-idp-goservice",
	"qits_maintenance_goservice": "qits-maintenance-goservice", "qits_maintenance_goservice_eventstream": "qits-maintenance-goservice",
	"qits_network_access_goservice": "qits-network-access-goservice", "qits_network_access_goservice_eventstream": "qits-network-access-goservice",
	"qits_observability_goservice": "qits-observability-goservice", "qits_observability_goservice_eventstream": "qits-observability-goservice",
	"qits_onboarding": "qits-onboarding", "qits_orchestrator": "qits-orchestrator-goservice", "qits_orchestrator_eventstream": "qits-orchestrator-goservice",
	"qits_projects": "qits-projects", "qits_projects_eventstream": "qits-projects", "qits_projects_goservice": "qits-projects-goservice",
	"qits_projects_goservice_eventstream": "qits-projects-goservice", "qits_release": "qits-release", "qits_release_eventstream": "qits-release",
	"qits_system": "qits-system-go", "qits_system_eventstream": "qits-system-go", "qits_toggles": "qits-toggles",
	"qits_workspaces_goservice": "qits-workspaces-goservice", "qits_workspaces_goservice_eventstream": "qits-workspaces-goservice",
}

type liveOwners struct{}

func (liveOwners) Application(db string) string { return liveDatabases[db] }
func (liveOwners) Available() bool              { return true }

const (
	// liveRelations is what the table walk read before partitions were
	// rolled up: 1,650 tables.
	liveRelations = 1650
	// livePartitions are the partitions among them: qits-observability keeps
	// 42 sources × 3 kinds (spans, logs, metrics) × 10 ring segments, all
	// partitions of its three telemetry tables.
	livePartitions = 42 * 3 * 10
	// liveTables is what the walk reports now: the other tables plus the
	// three partitioned ones.
	liveTables = liveRelations - livePartitions + 3
	// runtimeBytesPerExport is one export of the service's own runtime
	// metrics (Go, process, container, HTTP, OTel SDK: 58 series with the
	// full resource), measured with observability's estimator on the live
	// points of 2026-12-20.
	runtimeBytesPerExport = 81_700
	// queryLabel is as long as the average live statement label (105).
	queryLabel = 105
)

// liveFixture is the estate in the shape the reader returns it.
func liveFixture() (*postgres.Cluster, *postgres.Statements, *postgres.Tables) {
	names := make([]string, 0, len(liveDatabases))
	for name := range liveDatabases {
		names = append(names, name)
	}
	cl := &postgres.Cluster{MaxConnections: 200, ServerVersion: "18.4", RunningCount: map[string]int64{}, Blocked: map[string]int64{},
		WALSizeBytes: 1 << 30, WAL: &postgres.WALStats{Since: since}, Checkpoints: &postgres.CheckpointStats{Since: since}}
	st := &postgres.Statements{Calls: map[string]int64{}, Texts: map[int64]string{}, Since: since}
	t := &postgres.Tables{Databases: names, DeadTuples: map[string]int64{}}
	label := "SELECT " + strings.Repeat("x", queryLabel-len("SELECT "))
	id := int64(-1234567890123456789)
	for i, name := range names {
		cl.Databases = append(cl.Databases, postgres.DatabaseStats{Name: name, SizeBytes: 1 << 24, XactCommit: 1, BlksHit: 9, BlksRead: 1, Since: since})
		cl.Connections = append(cl.Connections, postgres.Connections{Database: name, State: "idle", Count: 3})
		st.Calls[name] = 1000
		// Every database full: ten top statements each, the most there can be.
		for range config.DefaultTopStatements {
			id++
			st.Top = append(st.Top, postgres.Statement{Database: name, QueryID: id, Query: label, Calls: 10, TotalMs: 5})
		}
		// Ten running queries in all.
		if i < 10 {
			cl.Running = append(cl.Running, postgres.RunningQuery{Database: name, QueryID: id, DurationSeconds: 1})
			st.Texts[id] = label
		}
	}
	// Table names of 22 characters, the live average.
	for i := range liveTables {
		db := names[i%len(names)]
		t.Tables = append(t.Tables, postgres.Table{Database: db, Name: fmt.Sprintf("application_table_%04d", i), Bytes: 1 << 20})
	}
	return cl, st, t
}

// liveSender is what every point carries: the resource otlpsend sends.
func liveSender() budget.Sender {
	return budget.Sender{ServiceName: "qits-database-service", Resource: map[string]string{"service.name": "qits-database-service"}}
}

// batches runs the three schedules once on the fixture and returns what
// they send.
func batches(t *testing.T) (fast, slow, stmts []metrics.Metric) {
	t.Helper()
	cl, st, tb := liveFixture()
	sink := &fakeSink{}
	c := New(Options{Reader: &fakeReader{cluster: cl, stmts: st, tables: tb}, Owners: liveOwners{}, Sink: sink,
		SampleInterval: config.DefaultSampleInterval, TableInterval: config.DefaultTableInterval,
		StatementInterval: config.DefaultStatementInterval,
		TopQueries:        config.DefaultTopQueries, TopStatements: config.DefaultTopStatements})
	c.Sample(context.Background())
	c.SampleTables(context.Background())
	c.SampleStatements(context.Background())
	if len(sink.batches) != 3 {
		t.Fatalf("sent %d batches", len(sink.batches))
	}
	return sink.batches[0], sink.batches[1], sink.batches[2]
}

// flows are the batches with their intervals, the runtime export included.
func flows(s budget.Sender, fast, slow, stmts []metrics.Metric, extraSlow int) []budget.Flow {
	return []budget.Flow{
		{Bytes: budget.BatchBytes(s, fast), Interval: config.DefaultSampleInterval},
		{Bytes: budget.BatchBytes(s, slow) + extraSlow, Interval: config.DefaultTableInterval},
		{Bytes: budget.BatchBytes(s, stmts), Interval: config.DefaultStatementInterval},
		{Bytes: runtimeBytesPerExport, Interval: config.DefaultRuntimeMetricInterval},
	}
}

// TestStoreBudget proves that with the default settings the table sizes
// stay in qits-observability's store for at least three table intervals:
// the bytes written in that time fit in the bytes the ring is sure to keep.
func TestStoreBudget(t *testing.T) {
	fast, slow, stmts := batches(t)
	s := liveSender()
	fl := flows(s, fast, slow, stmts, 0)
	wrap := budget.WrapTime(fl...)
	want := 3 * config.DefaultTableInterval

	t.Logf("kept bytes %d (%d of %d segments of %d)", budget.KeptBytes, budget.Segments-1, budget.Segments, budget.QuotaBytes/budget.Segments)
	for _, f := range fl {
		t.Logf("batch of %d bytes every %s: %.0f bytes in %s", f.Bytes, f.Interval, budget.BytesPerSecond(f)*want.Seconds(), want)
	}
	for _, m := range append(append(append([]metrics.Metric{}, fast...), slow...), stmts...) {
		b := budget.BatchBytes(s, []metrics.Metric{m})
		t.Logf("  %-34s %4d points %4d bytes each %7d bytes", m.Name, len(m.Points), b/max(len(m.Points), 1), b)
	}
	perWindow := budget.BytesPerSecond(fl...) * want.Seconds()
	t.Logf("written in %s: %.0f bytes; the ring wraps after %s", want, perWindow, wrap.Round(time.Second))

	// The table count that would still fit, for the README.
	perTable := budget.BatchBytes(s, []metrics.Metric{metricNamed(slow, "qits.db.table.size")}) / liveTables
	room := float64(budget.KeptBytes) - perWindow
	t.Logf("each table costs %d bytes per walk; room for %d more tables", perTable, int(room/float64(perTable)/3))

	if wrap < want {
		t.Fatalf("the ring wraps after %s, less than three table intervals (%s): table sizes would vanish", wrap.Round(time.Second), want)
	}
	// Every metric keeps its series at least three of its own intervals,
	// and at least the one minute qits-observability accepts.
	for _, b := range []struct {
		batch    []metrics.Metric
		interval time.Duration
	}{{fast, config.DefaultSampleInterval}, {slow, config.DefaultTableInterval}, {stmts, config.DefaultStatementInterval}} {
		for _, m := range b.batch {
			ttl, err := time.ParseDuration(m.Metadata[metrics.SeriesTTLKey])
			if err != nil || ttl < 3*b.interval || ttl < time.Minute {
				t.Errorf("%s keeps its series %s, interval %s", m.Name, m.Metadata[metrics.SeriesTTLKey], b.interval)
			}
		}
	}
}

// TestStoreBudgetNeedsTheRollup shows why partitions are rolled up: with
// every partition as its own table the store would not hold three walks.
func TestStoreBudgetNeedsTheRollup(t *testing.T) {
	fast, slow, stmts := batches(t)
	s := liveSender()
	perTable := budget.BatchBytes(s, []metrics.Metric{metricNamed(slow, "qits.db.table.size")}) / liveTables
	wrap := budget.WrapTime(flows(s, fast, slow, stmts, livePartitions*perTable)...)
	t.Logf("with %d table series the ring wraps after %s", liveRelations, wrap.Round(time.Second))
	if wrap >= 3*config.DefaultTableInterval {
		t.Fatalf("the rollup is not needed any more (wrap %s); drop this test and the README note", wrap)
	}
}

func metricNamed(batch []metrics.Metric, name string) metrics.Metric {
	for _, m := range batch {
		if m.Name == name {
			return m
		}
	}
	return metrics.Metric{Name: name}
}
