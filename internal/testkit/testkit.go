// Package testkit gives the tests a real Postgres with pg_stat_statements
// preloaded, and a monitoring role that has pg_monitor and nothing more.
//
// qits-integrations-golib/pgtest's embedded Postgres runs without
// shared_preload_libraries, may keep its data in memory, and counts as dead
// once it is stopped, so it cannot be restarted with the library. So Postgres
// starts a second server from pgtest's binaries, once per test package, with
// the library preloaded; Main stops it.
//
// The fixed names the tests use (the databases shop and e2e, the roles leaky
// and qits_monitor) are on that server, which no other process uses. Tests of
// one package share theirs.
package testkit

import (
	"context"
	"fmt"
	"net"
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
	// The server needs pgtest's binaries, which QITS_PGTEST_DSN's has not.
	os.Unsetenv("QITS_PGTEST_DSN")
	dir, err := os.MkdirTemp("", "qits-database-testkit-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", err)
		return 1
	}
	serverDir = dir
	defer os.RemoveAll(dir)
	defer func() { stop() }()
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
	admin := pgtest.AdminDSN(t)
	once.Do(func() { superDSN, setupErr = prepare(admin) })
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

// serverDir holds the package's server; stop ends it.
var (
	serverDir string
	stop      = func() {}
)

// start starts the server from the binaries of the Postgres at admin, and
// answers its superuser DSN to the database postgres.
func start(ctx context.Context, admin string) (string, error) {
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		return "", err
	}
	var bin string
	err = conn.QueryRow(ctx, "SELECT setting FROM pg_config WHERE name = 'BINDIR'").Scan(&bin)
	conn.Close(ctx)
	if err != nil {
		return "", err
	}
	port, err := freePort()
	if err != nil {
		return "", err
	}
	data, passwords, log := filepath.Join(serverDir, "data"), filepath.Join(serverDir, "password"), filepath.Join(serverDir, "log")
	if err := os.WriteFile(passwords, []byte("postgres"), 0o600); err != nil {
		return "", err
	}
	if out, err := exec.CommandContext(ctx, filepath.Join(bin, "initdb"), "--no-sync", "-A", "password", "-U", "postgres", "--pwfile", passwords, "-D", data).CombinedOutput(); err != nil {
		return "", fmt.Errorf("initdb: %w: %s", err, out)
	}
	// As the platform image does: utility statements (CREATE DATABASE and the
	// like) stay out of pg_stat_statements.
	options := "-p " + port
	for _, setting := range []string{"shared_preload_libraries=pg_stat_statements", "pg_stat_statements.track_utility=off", "track_io_timing=on",
		"listen_addresses=127.0.0.1", "unix_socket_directories=", "fsync=off", "synchronous_commit=off", "full_page_writes=off", "max_wal_size=32MB", "min_wal_size=32MB"} {
		options += " -c " + setting
	}
	// The server keeps its output open, so it goes to a file: a pipe would
	// never close.
	pgctl := filepath.Join(bin, "pg_ctl")
	if err := exec.CommandContext(ctx, pgctl, "start", "-w", "-t", "60", "-D", data, "-l", log, "-o", options).Run(); err != nil {
		out, _ := os.ReadFile(log)
		return "", fmt.Errorf("start Postgres with pg_stat_statements: %w: %s", err, out)
	}
	stop = func() { _ = exec.Command(pgctl, "stop", "-w", "-m", "immediate", "-D", data).Run() }
	return "postgres://postgres:postgres@127.0.0.1:" + port + "/postgres?sslmode=disable", nil
}

func freePort() (string, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer l.Close()
	_, port, err := net.SplitHostPort(l.Addr().String())
	return port, err
}

func prepare(admin string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	dsn, err := start(ctx, admin)
	if err != nil {
		return "", err
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return "", err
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
