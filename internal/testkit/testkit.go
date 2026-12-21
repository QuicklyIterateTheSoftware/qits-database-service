// Package testkit gives the tests a real Postgres with pg_stat_statements
// preloaded, and a monitoring role that has pg_monitor and nothing more.
//
// The Postgres is qits-integrations-golib/pgtest's embedded one. pgtest starts
// it without shared_preload_libraries, so Postgres sets the library with
// ALTER SYSTEM and restarts the server once per test package with its own
// pg_ctl, which keeps pgtest's start options.
//
// That restart, and the fixed names the tests use (the databases shop and
// e2e, the roles leaky and qits_monitor), need a server no other process
// uses. pgtest shares one server between every test process with the same
// TMPDIR, and uses QITS_PGTEST_DSN's server when that is set; so Main gives
// each test process a TMPDIR of its own and unsets QITS_PGTEST_DSN, and every
// package of this repository runs on a private server, as with a pgtest that
// starts one server per process. Tests of one package still share theirs.
package testkit

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// Main runs the package's tests with a pgtest Postgres of the process's own.
func Main(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	// pgtest reads both when it first starts its server, after this.
	os.Unsetenv("QITS_PGTEST_DSN")
	dir, err := os.MkdirTemp("", "qits-database-testkit-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", err)
		return 1
	}
	defer os.RemoveAll(dir)
	if err := os.Setenv("TMPDIR", dir); err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", err)
		return 1
	}
	return pgtest.Run(m)
}

// MonitorUser and MonitorPassword are the monitoring role's credentials.
const (
	MonitorUser     = "qits_monitor"
	MonitorPassword = "monitor-secret"
)

var (
	once     sync.Once
	superDSN string
	setupErr error
)

// Postgres is the superuser DSN of the package's Postgres, with
// pg_stat_statements preloaded and created in the database postgres, and the
// monitoring role in place.
func Postgres(t testing.TB) string {
	t.Helper()
	// pg_stat_statements is created in, and the tests read it from, the
	// database postgres: name it, rather than whichever database pgtest's DSN
	// carries.
	u, err := url.Parse(pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/postgres"
	dsn := u.String()
	once.Do(func() { superDSN, setupErr = prepare(dsn) })
	if setupErr != nil {
		t.Fatalf("testkit: %v", setupErr)
	}
	return superDSN
}

// MonitorDSN is the monitoring role's DSN to database (the same database as
// the superuser's when empty).
func MonitorDSN(t testing.TB, database string) string {
	t.Helper()
	return WithUser(t, Postgres(t), MonitorUser, MonitorPassword, database)
}

// WithUser is dsn with another user, password and, when not empty, database.
func WithUser(t testing.TB, dsn, user, password, database string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(user, password)
	if database != "" {
		u.Path = "/" + database
	}
	return u.String()
}

func prepare(dsn string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return "", err
	}
	var preload, dataDir string
	if err := conn.QueryRow(ctx, "SELECT current_setting('shared_preload_libraries'), current_setting('data_directory')").
		Scan(&preload, &dataDir); err != nil {
		conn.Close(ctx)
		return "", err
	}
	if !strings.Contains(preload, "pg_stat_statements") {
		if _, err := conn.Exec(ctx, "ALTER SYSTEM SET shared_preload_libraries = 'pg_stat_statements'"); err != nil {
			conn.Close(ctx)
			return "", err
		}
		// As the platform image does: utility statements (CREATE DATABASE
		// and the like) stay out of pg_stat_statements.
		if _, err := conn.Exec(ctx, "ALTER SYSTEM SET pg_stat_statements.track_utility = off"); err != nil {
			conn.Close(ctx)
			return "", err
		}
		if _, err := conn.Exec(ctx, "ALTER SYSTEM SET track_io_timing = on"); err != nil {
			conn.Close(ctx)
			return "", err
		}
		conn.Close(ctx)
		// pgtest keeps the binaries beside the data directory.
		pgctl := filepath.Join(filepath.Dir(dataDir), "binaries", "bin", "pg_ctl")
		// The server pg_ctl starts keeps its output open, so the output goes
		// to a file: a pipe would never close.
		logFile := filepath.Join(filepath.Dir(dataDir), "restart.log")
		cmd := exec.CommandContext(ctx, pgctl, "restart", "-w", "-m", "fast", "-t", "60", "-D", dataDir, "-l", logFile)
		if err := cmd.Run(); err != nil {
			out, _ := os.ReadFile(logFile)
			return "", fmt.Errorf("restart Postgres with pg_stat_statements: %w: %s", err, out)
		}
		if conn, err = connectRetry(ctx, dsn); err != nil {
			return "", err
		}
	}
	defer conn.Close(context.Background())
	for _, stmt := range []string{
		"CREATE EXTENSION IF NOT EXISTS pg_stat_statements",
		fmt.Sprintf(`DO $$ BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%[1]s') THEN
				CREATE ROLE %[1]s LOGIN PASSWORD '%[2]s' IN ROLE pg_monitor;
			END IF; END $$`, MonitorUser, MonitorPassword),
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return "", fmt.Errorf("%s: %w", strings.Fields(stmt)[0], err)
		}
	}
	return dsn, nil
}

func connectRetry(ctx context.Context, dsn string) (*pgx.Conn, error) {
	var last error
	for range 50 {
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			return conn, nil
		}
		last = err
		time.Sleep(100 * time.Millisecond)
	}
	return nil, last
}

// Exec runs statements on dsn, failing t on the first error.
func Exec(t testing.TB, dsn string, statements ...string) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, s := range statements {
		if _, err := conn.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}
