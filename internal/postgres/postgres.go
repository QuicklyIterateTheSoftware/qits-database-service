// Package postgres reads Postgres's own statistics with a monitoring role
// (pg_monitor). It never writes: every session is read-only, has a short
// statement timeout and is closed after use. One connection at a time is open
// per database.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"qits.wohlben.eu/qits-integrations-golib/db"
)

// ApplicationName is how the service's sessions show in pg_stat_activity.
const ApplicationName = "qits-database-service"

// ErrNoStatements means pg_stat_statements cannot be read in that database:
// the extension is not created there, or the library is not preloaded.
var ErrNoStatements = errors.New("pg_stat_statements is not available")

// Reader opens sessions with the monitoring role.
type Reader struct {
	// Base is the monitoring connection; its database is the primary one.
	Base *pgx.ConnConfig
	// StatementTimeout bounds each query.
	StatementTimeout time.Duration
	// ConnectTimeout bounds each connection attempt.
	ConnectTimeout time.Duration
	// TopQueries is how many running queries are read per database.
	TopQueries int
	// TopStatements is the most statements read per database: half by total
	// time, half by mean time.
	TopStatements int
	// LabelLength is the most characters a query label keeps.
	LabelLength int
}

// ConfigFromPrefix reads <prefix>_URL, _USERNAME and _PASSWORD, as the
// deployer injects a resource's connection.
func ConfigFromPrefix(prefix string) (*pgx.ConnConfig, error) {
	cfg, err := db.ConfigFromPrefix(prefix)
	if err != nil {
		return nil, err
	}
	return cfg.ConnConfig, nil
}

// Primary is the database of the monitoring connection.
func (r *Reader) Primary() string { return r.Base.Database }

// Connect opens a read-only session to database.
func (r *Reader) Connect(ctx context.Context, database string) (*pgx.Conn, error) {
	cfg := r.Base.Copy()
	if database != "" {
		cfg.Database = database
	}
	if r.ConnectTimeout > 0 {
		cfg.ConnectTimeout = r.ConnectTimeout
	}
	params := map[string]string{}
	for k, v := range cfg.RuntimeParams {
		params[k] = v
	}
	params["application_name"] = ApplicationName
	params["default_transaction_read_only"] = "on"
	if r.StatementTimeout > 0 {
		params["statement_timeout"] = strconv.FormatInt(r.StatementTimeout.Milliseconds(), 10)
	}
	params["lock_timeout"] = "1000"
	params["idle_in_transaction_session_timeout"] = "10000"
	cfg.RuntimeParams = params
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", cfg.Database, err)
	}
	return conn, nil
}

func closeConn(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}

// DatabaseStats are one database's numbers from pg_stat_database.
type DatabaseStats struct {
	Name         string
	SizeBytes    int64
	XactCommit   int64
	XactRollback int64
	BlksRead     int64
	BlksHit      int64
	TempFiles    int64
	TempBytes    int64
	Deadlocks    int64
	// Since is when the counters started: stats_reset, else the server start.
	Since time.Time
}

// Connections is the number of client sessions of a database in a state.
type Connections struct {
	Database string
	State    string
	Count    int64
}

// RunningQuery is one active query. Its text is never read: pg_stat_activity
// holds the literal values. QueryID is pg_stat_activity.query_id, the
// pg_stat_statements queryid; 0 when Postgres computed none.
type RunningQuery struct {
	Database        string
	QueryID         int64
	DurationSeconds float64
}

// WALStats are the cluster's pg_stat_wal counters.
type WALStats struct {
	Records     int64
	FPI         int64
	Bytes       int64
	BuffersFull int64
	Since       time.Time
}

// CheckpointStats are the pg_stat_checkpointer counters (Postgres 17+).
type CheckpointStats struct {
	Timed          int64
	Requested      int64
	WriteTimeMs    float64
	SyncTimeMs     float64
	BuffersWritten int64
	Since          time.Time
}

// Cluster is what one session to the primary database can read.
type Cluster struct {
	ServerVersionNum int
	ServerVersion    string
	MaxConnections   int64
	Started          time.Time
	Databases        []DatabaseStats
	Connections      []Connections
	Running          []RunningQuery
	// RunningCount and Blocked count active and blocked sessions per database.
	RunningCount map[string]int64
	Blocked      map[string]int64
	// WALSizeBytes is the size of pg_wal; WALSizeErr is why it is missing.
	WALSizeBytes int64
	WALSizeErr   error
	WAL          *WALStats
	Checkpoints  *CheckpointStats
}

// ConnectionStates are the states every database reports, zero or not, so a
// series does not vanish when its count drops to zero. Postgres knows more
// states; ConnectionState folds them into these four, so each database costs
// four series and the counts still add up to all its sessions.
var ConnectionStates = []string{"active", "idle", "idle in transaction", "other"}

// ConnectionState folds a pg_stat_activity state into one of
// ConnectionStates: "fastpath function call" is active work, "idle in
// transaction (aborted)" still holds its transaction open, and the rest
// ("disabled", no state) is "other".
func ConnectionState(state string) string {
	switch state {
	case "active", "fastpath function call":
		return "active"
	case "idle":
		return "idle"
	case "idle in transaction", "idle in transaction (aborted)":
		return "idle in transaction"
	default:
		return "other"
	}
}

// Cluster reads the cluster-wide statistics through one session.
func (r *Reader) Cluster(ctx context.Context) (*Cluster, error) {
	conn, err := r.Connect(ctx, "")
	if err != nil {
		return nil, err
	}
	defer closeConn(conn)
	c := &Cluster{RunningCount: map[string]int64{}, Blocked: map[string]int64{}}
	if err := conn.QueryRow(ctx, `SELECT current_setting('server_version_num')::int, current_setting('server_version'),
		current_setting('max_connections')::bigint, pg_postmaster_start_time()`).
		Scan(&c.ServerVersionNum, &c.ServerVersion, &c.MaxConnections, &c.Started); err != nil {
		return nil, fmt.Errorf("read the server settings: %w", err)
	}
	if c.Databases, err = databaseStats(ctx, conn); err != nil {
		return nil, err
	}
	if c.Connections, err = connections(ctx, conn); err != nil {
		return nil, err
	}
	if err := r.activity(ctx, conn, c); err != nil {
		return nil, err
	}
	if err := conn.QueryRow(ctx, `SELECT COALESCE(sum(size), 0)::bigint FROM pg_ls_waldir()`).Scan(&c.WALSizeBytes); err != nil {
		c.WALSizeErr = err
	}
	var w WALStats
	if err := conn.QueryRow(ctx, `SELECT wal_records, wal_fpi, wal_bytes::bigint, wal_buffers_full,
		COALESCE(stats_reset, pg_postmaster_start_time()) FROM pg_stat_wal`).
		Scan(&w.Records, &w.FPI, &w.Bytes, &w.BuffersFull, &w.Since); err != nil {
		return nil, fmt.Errorf("read pg_stat_wal: %w", err)
	}
	c.WAL = &w
	if c.ServerVersionNum >= 170000 {
		var cp CheckpointStats
		if err := conn.QueryRow(ctx, `SELECT num_timed, num_requested, write_time, sync_time, buffers_written,
			COALESCE(stats_reset, pg_postmaster_start_time()) FROM pg_stat_checkpointer`).
			Scan(&cp.Timed, &cp.Requested, &cp.WriteTimeMs, &cp.SyncTimeMs, &cp.BuffersWritten, &cp.Since); err != nil {
			return nil, fmt.Errorf("read pg_stat_checkpointer: %w", err)
		}
		c.Checkpoints = &cp
	}
	return c, nil
}

func databaseStats(ctx context.Context, conn *pgx.Conn) ([]DatabaseStats, error) {
	rows, err := conn.Query(ctx, `SELECT d.datname, pg_database_size(d.oid), s.xact_commit, s.xact_rollback,
		s.blks_read, s.blks_hit, s.temp_files, s.temp_bytes, s.deadlocks,
		COALESCE(s.stats_reset, pg_postmaster_start_time())
		FROM pg_database d JOIN pg_stat_database s ON s.datid = d.oid
		WHERE NOT d.datistemplate AND d.datallowconn ORDER BY d.datname`)
	if err != nil {
		return nil, fmt.Errorf("read pg_stat_database: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (DatabaseStats, error) {
		var d DatabaseStats
		err := row.Scan(&d.Name, &d.SizeBytes, &d.XactCommit, &d.XactRollback, &d.BlksRead, &d.BlksHit,
			&d.TempFiles, &d.TempBytes, &d.Deadlocks, &d.Since)
		return d, err
	})
	if err != nil {
		return nil, fmt.Errorf("read pg_stat_database: %w", err)
	}
	return out, nil
}

func connections(ctx context.Context, conn *pgx.Conn) ([]Connections, error) {
	rows, err := conn.Query(ctx, `SELECT datname, COALESCE(state, 'unknown'), count(*) FROM pg_stat_activity
		WHERE datname IS NOT NULL AND backend_type = 'client backend' GROUP BY 1, 2 ORDER BY 1, 2`)
	if err != nil {
		return nil, fmt.Errorf("read pg_stat_activity: %w", err)
	}
	read, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Connections, error) {
		var c Connections
		err := row.Scan(&c.Database, &c.State, &c.Count)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("read pg_stat_activity: %w", err)
	}
	return foldConnections(read), nil
}

// foldConnections sums the counts per database and folded state, in the
// order they first appear.
func foldConnections(in []Connections) []Connections {
	var out []Connections
	at := map[[2]string]int{}
	for _, c := range in {
		c.State = ConnectionState(c.State)
		k := [2]string{c.Database, c.State}
		if i, ok := at[k]; ok {
			out[i].Count += c.Count
			continue
		}
		at[k] = len(out)
		out = append(out, c)
	}
	return out
}

// activity reads the longest running queries per database, and the active
// and blocked session counts. The service's own session is left out.
func (r *Reader) activity(ctx context.Context, conn *pgx.Conn, c *Cluster) error {
	rows, err := conn.Query(ctx, `SELECT datname, COALESCE(query_id, 0), EXTRACT(EPOCH FROM clock_timestamp() - query_start)::float8
		FROM (SELECT datname, query_id, query_start,
			row_number() OVER (PARTITION BY datname ORDER BY query_start) AS rn
			FROM pg_stat_activity
			WHERE state = 'active' AND backend_type = 'client backend' AND pid <> pg_backend_pid()
				AND datname IS NOT NULL AND query_start IS NOT NULL) a
		WHERE rn <= $1 ORDER BY datname, rn`, max(r.TopQueries, 1))
	if err != nil {
		return fmt.Errorf("read the running queries: %w", err)
	}
	running, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (RunningQuery, error) {
		var q RunningQuery
		err := row.Scan(&q.Database, &q.QueryID, &q.DurationSeconds)
		return q, err
	})
	if err != nil {
		return fmt.Errorf("read the running queries: %w", err)
	}
	c.Running = mergeRunning(running)

	rows, err = conn.Query(ctx, `SELECT datname,
		count(*) FILTER (WHERE state = 'active' AND pid <> pg_backend_pid()),
		count(*) FILTER (WHERE cardinality(pg_blocking_pids(pid)) > 0)
		FROM pg_stat_activity WHERE datname IS NOT NULL AND backend_type = 'client backend' GROUP BY datname`)
	if err != nil {
		return fmt.Errorf("read the blocked queries: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var active, blocked int64
		if err := rows.Scan(&name, &active, &blocked); err != nil {
			return fmt.Errorf("read the blocked queries: %w", err)
		}
		c.RunningCount[name], c.Blocked[name] = active, blocked
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the blocked queries: %w", err)
	}
	return nil
}

// mergeRunning keeps the longest duration of the running queries of one
// database that share a query id.
func mergeRunning(in []RunningQuery) []RunningQuery {
	type key struct {
		db string
		id int64
	}
	index := map[key]int{}
	var out []RunningQuery
	for _, q := range in {
		k := key{q.Database, q.QueryID}
		if i, ok := index[k]; ok {
			if q.DurationSeconds > out[i].DurationSeconds {
				out[i].DurationSeconds = q.DurationSeconds
			}
			continue
		}
		index[k] = len(out)
		out = append(out, q)
	}
	return out
}

// Statement is one pg_stat_statements entry, summed over users.
type Statement struct {
	Database string
	QueryID  int64
	// Query is the shortened text.
	Query   string
	Calls   int64
	TotalMs float64
	MeanMs  float64
}

// Statements is what pg_stat_statements tells, for every database.
type Statements struct {
	// Top are the top statements per database by total and by mean time;
	// read only when asked for.
	Top []Statement
	// Calls is the number of statements run per database, the sum of calls.
	Calls map[string]int64
	// Since is when the counters started: the view's stats_reset, else the
	// server start.
	Since time.Time
	// Texts are the labels of the query ids asked for, by id; an id with no
	// entry, or whose text QueryLabel refuses, is missing.
	Texts map[int64]string
}

// Statements reads pg_stat_statements through a session to database, the one
// that holds the extension, and the labels of the query ids in ids (those of
// the running queries). With top it also reads the top statements; without,
// Top stays empty. It returns ErrNoStatements when the extension is missing
// there or the library is not preloaded.
func (r *Reader) Statements(ctx context.Context, database string, ids []int64, top bool) (*Statements, error) {
	conn, err := r.Connect(ctx, database)
	if err != nil {
		return nil, err
	}
	defer closeConn(conn)
	var installed bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')`).Scan(&installed); err != nil {
		return nil, fmt.Errorf("look for pg_stat_statements: %w", err)
	}
	if !installed {
		return nil, fmt.Errorf("%w: no extension in database %s", ErrNoStatements, conn.Config().Database)
	}
	s := &Statements{Calls: map[string]int64{}, Texts: map[int64]string{}}
	if top {
		all, err := r.top(ctx, conn)
		if err != nil {
			return nil, err
		}
		s.Top = labelStatements(all, r.LabelLength)
	}
	rows, err := conn.Query(ctx, `SELECT d.datname, sum(s.calls)::bigint FROM pg_stat_statements s
		JOIN pg_database d ON d.oid = s.dbid GROUP BY d.datname`)
	if err != nil {
		return nil, statementsErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var calls int64
		if err := rows.Scan(&name, &calls); err != nil {
			return nil, statementsErr(err)
		}
		s.Calls[name] = calls
	}
	if err := rows.Err(); err != nil {
		return nil, statementsErr(err)
	}
	if err := conn.QueryRow(ctx, `SELECT COALESCE((SELECT stats_reset FROM pg_stat_statements_info), pg_postmaster_start_time())`).
		Scan(&s.Since); err != nil {
		return nil, statementsErr(err)
	}
	if len(ids) > 0 {
		rows, err := conn.Query(ctx, `SELECT queryid, min(query) FROM pg_stat_statements
			WHERE queryid = ANY($1) GROUP BY queryid`, ids)
		if err != nil {
			return nil, statementsErr(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			var text string
			if err := rows.Scan(&id, &text); err != nil {
				return nil, statementsErr(err)
			}
			if label, ok := QueryLabel(text, r.LabelLength); ok {
				s.Texts[id] = label
			}
		}
		if err := rows.Err(); err != nil {
			return nil, statementsErr(err)
		}
	}
	return s, nil
}

// top reads at most TopStatements statements per database: the first half
// (rounded up) by total time, the rest by mean time, so a slow but rare
// statement still shows. A statement in both rankings counts once, so the
// list is never longer than TopStatements.
func (r *Reader) top(ctx context.Context, conn *pgx.Conn) ([]Statement, error) {
	n := max(r.TopStatements, 1)
	byTotal, byMean := n-n/2, n/2
	rows, err := conn.Query(ctx, `WITH agg AS (
			SELECT dbid, queryid, min(query) AS query, sum(calls)::bigint AS calls,
				sum(total_exec_time)::float8 AS total
			FROM pg_stat_statements WHERE queryid IS NOT NULL GROUP BY dbid, queryid),
		ranked AS (
			SELECT *, row_number() OVER (PARTITION BY dbid ORDER BY total DESC) AS by_total,
				row_number() OVER (PARTITION BY dbid ORDER BY total / greatest(calls, 1) DESC) AS by_mean
			FROM agg)
		SELECT d.datname, r.queryid, r.query, r.calls, r.total
		FROM ranked r JOIN pg_database d ON d.oid = r.dbid
		WHERE r.by_total <= $1 OR r.by_mean <= $2
		ORDER BY d.datname, r.total DESC`, byTotal, byMean)
	if err != nil {
		return nil, statementsErr(err)
	}
	all, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Statement, error) {
		var st Statement
		err := row.Scan(&st.Database, &st.QueryID, &st.Query, &st.Calls, &st.TotalMs)
		if st.Calls > 0 {
			st.MeanMs = st.TotalMs / float64(st.Calls)
		}
		return st, err
	})
	if err != nil {
		return nil, statementsErr(err)
	}
	return all, nil
}

// labelStatements gives each statement its label and leaves out the ones
// QueryLabel refuses.
func labelStatements(in []Statement, labelLength int) []Statement {
	out := make([]Statement, 0, len(in))
	for _, st := range in {
		label, ok := QueryLabel(st.Query, labelLength)
		if !ok {
			continue
		}
		st.Query = label
		out = append(out, st)
	}
	return out
}

// statementsErr marks the errors of a missing preload or view as
// ErrNoStatements.
func statementsErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "55000" || pgErr.Code == "42P01" || pgErr.Code == "42883") {
		return fmt.Errorf("%w: %s", ErrNoStatements, pgErr.Message)
	}
	return fmt.Errorf("read pg_stat_statements: %w", err)
}

// Table is one table's total size: heap, indexes and TOAST.
type Table struct {
	Database string
	// Name is schema-qualified unless the schema is public. A partitioned
	// table is one Table under the name of its top table.
	Name string
	// Bytes is heap, indexes and TOAST, summed over all partitions.
	Bytes int64
}

// DatabaseError is a database the table walk could not read.
type DatabaseError struct {
	Database string
	Err      error
}

// Tables is one walk over every database.
type Tables struct {
	// Databases are the databases walked, in order.
	Databases []string
	Tables    []Table
	// DeadTuples is the sum of n_dead_tup per database.
	DeadTuples map[string]int64
	// StatementsDatabase is the first database (the primary first) that holds
	// the pg_stat_statements extension; empty when none does.
	StatementsDatabase string
	// Failed are the databases the walk skipped.
	Failed []DatabaseError
}

// Tables walks every database that takes connections, one session at a time.
// A database that cannot be read is listed in Failed and skipped; only a
// failure to list the databases fails the walk.
func (r *Reader) Tables(ctx context.Context) (*Tables, error) {
	names, err := r.databases(ctx)
	if err != nil {
		return nil, err
	}
	t := &Tables{DeadTuples: map[string]int64{}}
	primary := r.Primary()
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hasStatements, err := r.walk(ctx, name, t)
		if err != nil {
			t.Failed = append(t.Failed, DatabaseError{Database: name, Err: err})
			continue
		}
		t.Databases = append(t.Databases, name)
		if hasStatements && (t.StatementsDatabase == "" || name == primary) {
			t.StatementsDatabase = name
		}
	}
	return t, nil
}

func (r *Reader) databases(ctx context.Context) ([]string, error) {
	conn, err := r.Connect(ctx, "")
	if err != nil {
		return nil, err
	}
	defer closeConn(conn)
	rows, err := conn.Query(ctx, `SELECT datname FROM pg_database WHERE NOT datistemplate AND datallowconn ORDER BY datname`)
	if err != nil {
		return nil, fmt.Errorf("list the databases: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list the databases: %w", err)
	}
	return names, nil
}

// walk reads one database's table sizes and dead tuples, and whether it holds
// pg_stat_statements.
func (r *Reader) walk(ctx context.Context, name string, t *Tables) (bool, error) {
	conn, err := r.Connect(ctx, name)
	if err != nil {
		return false, err
	}
	defer closeConn(conn)
	// A partition counts toward the top table of its tree: the pie shows one
	// slice for a partitioned table, and the series count stays at the number
	// of tables the applications made (qits-observability alone has 30
	// partitions per source).
	rows, err := conn.Query(ctx, `SELECT CASE WHEN n.nspname = 'public' THEN t.relname ELSE n.nspname || '.' || t.relname END,
			sum(pg_total_relation_size(c.oid))::bigint
		FROM pg_class c
		JOIN pg_class t ON t.oid = COALESCE(pg_partition_root(c.oid), c.oid)
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE c.relkind IN ('r', 'm') AND n.nspname <> 'information_schema'
			AND n.nspname NOT LIKE 'pg\_%'
		GROUP BY 1 ORDER BY 1`)
	if err != nil {
		return false, fmt.Errorf("read the table sizes: %w", err)
	}
	tables, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Table, error) {
		tb := Table{Database: name}
		err := row.Scan(&tb.Name, &tb.Bytes)
		return tb, err
	})
	if err != nil {
		return false, fmt.Errorf("read the table sizes: %w", err)
	}
	var lo bool
	var loBytes int64
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_largeobject_metadata),
		pg_total_relation_size('pg_catalog.pg_largeobject')`).Scan(&lo, &loBytes); err != nil {
		return false, fmt.Errorf("read the large objects: %w", err)
	}
	if lo {
		tables = append(tables, Table{Database: name, Name: "pg_largeobject", Bytes: loBytes})
	}
	var dead int64
	var hasStatements bool
	if err := conn.QueryRow(ctx, `SELECT COALESCE((SELECT sum(n_dead_tup) FROM pg_stat_all_tables
			WHERE schemaname <> 'information_schema' AND schemaname NOT LIKE 'pg\_%'), 0)::bigint,
		EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')`).Scan(&dead, &hasStatements); err != nil {
		return false, fmt.Errorf("read the dead tuples: %w", err)
	}
	t.Tables = append(t.Tables, tables...)
	t.DeadTuples[name] = dead
	return hasStatements, nil
}
