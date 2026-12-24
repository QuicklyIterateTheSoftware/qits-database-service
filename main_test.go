package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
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

// receiver stands in for qits-observability, both on plain HTTP (the URL it
// returns) and as https://observability.qits.test, the address QITS_DOMAIN=test
// gives, which may get the bearer. Nothing leaves this machine.
func receiver(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	plain := httptest.NewServer(handler)
	t.Cleanup(plain.Close)
	secure := httptest.NewTLSServer(handler)
	t.Cleanup(secure.Close)
	old := http.DefaultTransport
	redirected := secure.Client().Transport.(*http.Transport).Clone()
	redirected.TLSClientConfig.ServerName = "example.com" // a name of the test certificate
	redirected.Proxy = nil
	redirected.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "observability.qits.test:443" {
			addr = secure.Listener.Addr().String()
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	http.DefaultTransport = redirected
	t.Cleanup(func() { http.DefaultTransport = old })
	return plain.URL
}

// start runs the service until it listens and is ready; stop ends it and
// waits, so the shutdown flush is over when it returns.
func start(t *testing.T) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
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
	return func() {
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
}

func TestRunWithoutIdpClientSendsNothing(t *testing.T) {
	for _, name := range []string{"QITS_TELEMETRY_ENDPOINT", "QITS_DOMAIN"} {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int32
			url := receiver(t, func(http.ResponseWriter, *http.Request) { requests.Add(1) })
			env(t, "")
			if name == "QITS_DOMAIN" {
				t.Setenv(name, "test")
			} else {
				t.Setenv(name, url)
			}
			logs, err := os.CreateTemp(t.TempDir(), "stderr")
			if err != nil {
				t.Fatal(err)
			}
			defer logs.Close()
			stderr := os.Stderr
			os.Stderr = logs
			t.Cleanup(func() { os.Stderr = stderr })

			start(t)()

			if n := requests.Load(); n != 0 {
				t.Fatalf("%d requests sent without an idp client", n)
			}
			out, err := os.ReadFile(logs.Name())
			if err != nil {
				t.Fatal(err)
			}
			if n := strings.Count(string(out), `level=WARN msg="no idp client`); n != 1 {
				t.Fatalf("%d warnings about the idp client in:\n%s", n, out)
			}
			if strings.Contains(string(out), "no telemetry endpoint") {
				t.Fatalf("a second warning about sending:\n%s", out)
			}
		})
	}
}

func TestRunWithIdpClientSendsWithBearer(t *testing.T) {
	var metricsSent, logsSent atomic.Bool
	var unsigned atomic.Int32
	receiver(t, func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			unsigned.Add(1)
			return
		}
		switch r.URL.Path {
		case "/observability/api/otel/v1/metrics":
			if bytes.Contains(body, []byte("qits.db.up")) {
				metricsSent.Store(true)
			}
		case "/observability/api/otel/v1/logs":
			logsSent.Store(true)
		}
	})
	env(t, "")
	t.Setenv("QITS_DOMAIN", "test")
	idp := testkit.NewIdp(t)
	t.Setenv("QITS_RESOURCE_IDP_URL", idp.URL)
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", "dev-qits-database-service")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", "secret")

	stop := start(t)
	deadline := time.Now().Add(20 * time.Second)
	for !metricsSent.Load() && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	stop()

	if !metricsSent.Load() || !logsSent.Load() {
		t.Fatalf("database metrics sent: %v, logs sent: %v", metricsSent.Load(), logsSent.Load())
	}
	if n := unsigned.Load(); n != 0 {
		t.Fatalf("%d requests without a bearer", n)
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
