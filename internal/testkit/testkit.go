// Package testkit gives the tests a real Postgres with pg_stat_statements
// preloaded, and a monitoring role that has pg_monitor and nothing more.
//
// qits-integrations-golib/pgtest's embedded Postgres runs without
// shared_preload_libraries, may keep its data in memory, and counts as dead
// once it is stopped, so it cannot be restarted with the library. So Postgres
// starts a second server from pgtest's binaries, once per test package, with
// the library preloaded; Main stops it. It stops it with a signal of its own:
// pgtest may have removed the binaries, pg_ctl with them, when its Run returns.
//
// The fixed names the tests use (the databases shop and e2e, the roles leaky
// and qits_monitor) are on that server, which no other process uses. Tests of
// one package share theirs.
package testkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

// Main runs the package's tests with a pgtest Postgres of the process's own.
func Main(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) (code int) {
	// The server needs pgtest's binaries, which QITS_PGTEST_DSN's has not.
	os.Unsetenv("QITS_PGTEST_DSN")
	dir, err := os.MkdirTemp("", "qits-database-testkit-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", err)
		return 1
	}
	serverDir = dir
	defer func() { code = finish(code, stop, dir) }()
	return pgtest.Run(m)
}

// finish stops the server, then removes its directory, and answers the exit
// code. A failed stop fails the package, as go test hides what a passing one
// prints, and keeps the directory: the server may still use it.
func finish(code int, stop func() error, dir string) int {
	if err := stop(); err != nil {
		fmt.Fprintln(os.Stderr, "testkit:", err)
		if code == 0 {
			return 1
		}
		return code
	}
	os.RemoveAll(dir)
	return code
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
	stop      = func() error { return nil }
)

// stopWait is how long the server has to end.
const stopWait = 10 * time.Second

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
	return startFrom(ctx, bin, serverDir, &stop)
}

// startFrom starts a server in dir from the binaries in bin, and sets stop to
// what ends it. Another process can take the port between the pick and the
// bind, so it is picked last, and a failed start takes another one, on the
// same data directory.
func startFrom(ctx context.Context, bin, dir string, stop *func() error) (string, error) {
	data, passwords, log := filepath.Join(dir, "data"), filepath.Join(dir, "password"), filepath.Join(dir, "log")
	if err := os.WriteFile(passwords, []byte("postgres"), 0o600); err != nil {
		return "", err
	}
	if out, err := exec.CommandContext(ctx, filepath.Join(bin, "initdb"), "--no-sync", "-A", "password", "-U", "postgres", "--pwfile", passwords, "-D", data).CombinedOutput(); err != nil {
		return "", fmt.Errorf("initdb: %w: %s", err, out)
	}
	// As the platform image does: utility statements (CREATE DATABASE and the
	// like) stay out of pg_stat_statements.
	options := ""
	for _, setting := range []string{"shared_preload_libraries=pg_stat_statements", "pg_stat_statements.track_utility=off", "track_io_timing=on",
		"listen_addresses=127.0.0.1", "unix_socket_directories=", "fsync=off", "synchronous_commit=off", "full_page_writes=off", "max_wal_size=32MB", "min_wal_size=32MB"} {
		options += " -c " + setting
	}
	// The server keeps its output open, so it goes to a file: a pipe would
	// never close.
	pgctl := filepath.Join(bin, "pg_ctl")
	// Set first: a start that gives up waiting leaves the server running.
	*stop = func() error { return stopServer(data, stopWait) }
	var last error
	for range attempts {
		port, err := pickPort()
		if err != nil {
			return "", err
		}
		err = exec.CommandContext(ctx, pgctl, "start", "-w", "-t", "60", "-D", data, "-l", log, "-o", "-p "+port+options).Run()
		if err == nil {
			return "postgres://postgres:postgres@127.0.0.1:" + port + "/postgres?sslmode=disable", nil
		}
		// The log holds every attempt's.
		out, _ := os.ReadFile(log)
		last = fmt.Errorf("start Postgres with pg_stat_statements: %w: %s", err, out)
	}
	return "", last
}

// attempts is how many ports startFrom tries.
const attempts = 3

// pickPort is freePort; a test replaces it to hand out a taken port.
var pickPort = freePort

// stopServer ends the server on data as pg_ctl stop -m immediate does, without
// needing any program of Postgres, and waits up to wait for it to be gone.
func stopServer(data string, wait time.Duration) error {
	raw, err := os.ReadFile(filepath.Join(data, "postmaster.pid"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stop Postgres on %s: %w", data, err)
	}
	first, _, _ := strings.Cut(string(raw), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(first))
	// 0 and below name process groups, and 1 is init.
	if err != nil || pid <= 1 {
		return fmt.Errorf("stop Postgres on %s: no pid of a server in postmaster.pid: %q", data, first)
	}
	if err := syscall.Kill(pid, syscall.SIGQUIT); errors.Is(err, syscall.ESRCH) {
		return nil
	} else if err != nil {
		return fmt.Errorf("stop Postgres on %s, pid %d: %w", data, pid, err)
	}
	for deadline := time.Now().Add(wait); running(pid); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return fmt.Errorf("stop Postgres on %s: pid %d still runs after %s", data, pid, wait)
		}
	}
	return nil
}

// running: pid runs, and is no zombie that waits for a reaper, as in a
// container without an init.
func running(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return !os.IsNotExist(err) || runtime.GOOS != "linux"
	}
	// The state follows the command, which is in parentheses.
	state := strings.TrimSpace(string(raw[bytes.LastIndexByte(raw, ')')+1:]))
	return !strings.HasPrefix(state, "Z")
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
