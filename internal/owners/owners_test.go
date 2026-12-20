package owners

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestHTTPSourceReadsOwners(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != Path || r.Header.Get("Accept") != "application/json" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"claims":[{"database":"qits_ci","applicationName":"qits-ci","environmentName":"dev","resourceName":"db","roleName":"qits_ci","server":"public"},{"database":"","applicationName":"x"},{"database":"y","applicationName":""}]}`)
	}))
	defer srv.Close()
	m, err := (&HTTPSource{BaseURL: srv.URL + "/"}).Owners(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 1 || m["qits_ci"] != "qits-ci" {
		t.Fatalf("owners = %v", m)
	}
}

func TestHTTPSourceFailures(t *testing.T) {
	status := http.StatusForbidden
	body := "no"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	s := &HTTPSource{BaseURL: srv.URL, Client: srv.Client()}
	if _, err := s.Owners(context.Background()); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("err = %v", err)
	}
	status, body = http.StatusOK, "{"
	if _, err := s.Owners(context.Background()); err == nil || !strings.Contains(err.Error(), "not a list of claims") {
		t.Fatalf("err = %v", err)
	}
	if _, err := (&HTTPSource{BaseURL: "http://127.0.0.1:1"}).Owners(context.Background()); err == nil {
		t.Fatal("no error for a refused connection")
	}
	if _, err := (&HTTPSource{BaseURL: "://x"}).Owners(context.Background()); err == nil {
		t.Fatal("no error for a bad origin")
	}
}

type fakeSource struct {
	calls atomic.Int32
	m     map[string]string
	err   error
}

func (f *fakeSource) Owners(context.Context) (map[string]string, error) {
	f.calls.Add(1)
	return f.m, f.err
}

func TestCacheKeepsLastMapOnFailure(t *testing.T) {
	src := &fakeSource{m: map[string]string{"a": "app-a"}}
	c := NewCache(src, quiet())
	if c.Application("a") != Unknown || c.Available() {
		t.Fatal("a cache never read knows an owner")
	}
	if err := c.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.Application("a") != "app-a" || c.Application("b") != Unknown || !c.Available() {
		t.Fatal("the read map is not used")
	}
	src.err = errors.New("down")
	if err := c.Refresh(context.Background()); err == nil {
		t.Fatal("no error")
	}
	if c.Application("a") != "app-a" || c.Available() {
		t.Fatal("a failure dropped the map or still reports available")
	}
	// A second failure in a row stays quiet and changes nothing.
	_ = c.Refresh(context.Background())
	if c.Application("a") != "app-a" {
		t.Fatal("map lost")
	}
}

func TestNilSourceAndDefaultLogger(t *testing.T) {
	c := NewCache(nil, nil)
	if err := c.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.Run(ctx, time.Millisecond) // returns at once
	if c.Application("x") != Unknown {
		t.Fatal("owner without source")
	}
}

func TestRunRefreshesUntilCancelled(t *testing.T) {
	src := &fakeSource{err: errors.New("down")}
	c := NewCache(src, quiet())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx, 5*time.Millisecond); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for src.calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	cancel()
	<-done
	if src.calls.Load() < 3 {
		t.Fatalf("calls = %d", src.calls.Load())
	}
}
