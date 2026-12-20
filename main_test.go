package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func env(t *testing.T, telemetryURL string) {
	t.Setenv("QITS_DOMAIN", "")
	t.Setenv("QITS_HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("QITS_INGRESS_TLS_ENABLED", "false")
	t.Setenv("QITS_RESOURCE_IDP_URL", "")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "")
	t.Setenv("QITS_TELEMETRY_ENDPOINT", telemetryURL)
	t.Setenv("QITS_DATABASE_DEPLOYMENTS_URL", "")
	t.Setenv("QITS_RESOURCE_MONITOR_URL", "jdbc:postgresql://127.0.0.1:1/postgres?sslmode=disable")
	t.Setenv("QITS_RESOURCE_MONITOR_USERNAME", testkit.MonitorUser)
	t.Setenv("QITS_RESOURCE_MONITOR_PASSWORD", testkit.MonitorPassword)
}

func TestRunServesHealthAndSends(t *testing.T) {
	var metricsPosts atomic.Int32
	var sawTables atomic.Bool
	otel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/metrics" {
			metricsPosts.Add(1)
			if bytes.Contains(body, []byte("qits.db.table.size")) {
				sawTables.Store(true)
			}
		}
	}))
	defer otel.Close()
	// Start Postgres before env blanks QITS_DOMAIN: with no cached binaries,
	// as on CI, pgtest needs it to download them.
	dsn := testkit.Postgres(t)
	env(t, otel.URL)
	idp := testkit.NewIdp(t)
	t.Setenv("QITS_RESOURCE_IDP_URL", idp.URL)
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "dev-qits-database-service")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")
	var claimsRead atomic.Bool
	deployments := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claimsRead.Store(true)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"claims":[{"database":"postgres","applicationName":"qits-oci-postgresql"}]}`)
	}))
	defer deployments.Close()
	t.Setenv("QITS_DATABASE_DEPLOYMENTS_URL", deployments.URL)
	port := dsn[strings.LastIndex(dsn, ":")+1 : strings.LastIndex(dsn, "/")]
	t.Setenv("QITS_RESOURCE_MONITOR_URL", "jdbc:postgresql://127.0.0.1:"+port+"/postgres?sslmode=disable")

	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan net.Addr, 1)
	errCh := make(chan error, 1)
	go func() { errCh <- run(ctx, func(plain, _ net.Addr) { addrCh <- plain }) }()
	var addr net.Addr
	select {
	case addr = <-addrCh:
	case err := <-errCh:
		t.Fatalf("run stopped early: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("no listener")
	}
	res, err := http.Get("http://" + addr.String() + "/database/q/health/ready")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("ready = %d", res.StatusCode)
	}
	deadline := time.Now().Add(20 * time.Second)
	for !sawTables.Load() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !sawTables.Load() {
		t.Fatalf("no table sizes sent (%d metric posts)", metricsPosts.Load())
	}
	if !claimsRead.Load() {
		t.Fatal("the database claims were not read")
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("no shutdown")
	}
}

func TestRunStaysUpWhenPostgresIsDown(t *testing.T) {
	env(t, "")
	ctx, cancel := context.WithCancel(context.Background())
	addrCh := make(chan net.Addr, 1)
	errCh := make(chan error, 1)
	go func() { errCh <- run(ctx, func(plain, _ net.Addr) { addrCh <- plain }) }()
	addr := <-addrCh
	res, err := http.Get("http://" + addr.String() + "/database/q/health/ready")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("ready = %d while Postgres is down", res.StatusCode)
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestRunRefusesBadSettings(t *testing.T) {
	env(t, "")
	t.Setenv("QITS_RESOURCE_MONITOR_URL", "")
	if err := run(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "monitoring connection") {
		t.Fatalf("err = %v", err)
	}
	env(t, "")
	t.Setenv("QITS_DATABASE_SAMPLE_INTERVAL", "never")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("no error for a bad interval")
	}
	env(t, "")
	t.Setenv("QITS_HTTP_ADDR", "256.0.0.1:99999")
	if err := run(context.Background(), nil); err == nil {
		t.Fatal("no error for a bad address")
	}
}

func TestNewLoggerFansOut(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger("x", true, &buf).With("k", "v").WithGroup("g")
	log.Info("hello", "a", 1)
	if !strings.Contains(buf.String(), "hello") || !strings.Contains(buf.String(), "k=v") {
		t.Fatalf("log = %q", buf.String())
	}
	buf.Reset()
	newLogger("x", false, &buf).Debug("hidden")
	if buf.Len() != 0 {
		t.Fatal("debug written")
	}
}
