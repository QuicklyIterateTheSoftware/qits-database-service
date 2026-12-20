package otlpsend

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
)

type staticToken string

func (s staticToken) Token(context.Context) (string, error) { return string(s), nil }

type failingToken struct{}

func (failingToken) Token(context.Context) (string, error) { return "", errors.New("idp down") }

func tableSize() metrics.Metric {
	m := metrics.Metric{Name: "qits.db.table.size", Unit: "By", Kind: metrics.Gauge, Integer: true}
	m.Add(8192, time.Time{}, "database", "qits_ci", "table", "builds", "application", "qits-ci")
	m.Add(16384, time.Time{}, "database", "qits_ci", "table", "pg_largeobject", "application", "qits-ci")
	m.Declare(2, 15*time.Minute)
	m.Metadata[metrics.ChartKey] = "pie"
	m.Metadata[metrics.ChartLevelsKey] = "database,table"
	return m
}

func TestBuildCarriesMetadataAndKinds(t *testing.T) {
	start := time.Unix(100, 0)
	now := time.Unix(200, 0)
	sum := metrics.Metric{Name: "qits.db.transactions", Kind: metrics.Sum, Integer: true}
	sum.Add(7, start, "database", "a", "result", "commit")
	sum.Add(1, time.Time{}, "database", "a", "result", "rollback")
	ratio := metrics.Metric{Name: "qits.db.cache.hit_ratio", Kind: metrics.Gauge}
	ratio.Add(0.25, time.Time{}, "database", "a")

	req := Build(Resource([]attribute.KeyValue{
		attribute.String("service.name", "qits-database-service"),
		attribute.String("service.version", "abc"), attribute.String("telemetry.sdk.language", "go"),
		attribute.String("qits.workspace.id", "w1"),
	}), []metrics.Metric{tableSize(), sum, ratio}, now)

	// Only the attributes that choose the source are sent.
	rm := req.ResourceMetrics[0]
	if len(rm.Resource.Attributes) != 2 || rm.Resource.Attributes[0].Value.GetStringValue() != "qits-database-service" ||
		rm.Resource.Attributes[1].Key != "qits.workspace.id" {
		t.Fatalf("resource = %v", rm.Resource)
	}
	if !anyValue(attribute.BoolValue(true)).GetBoolValue() || anyValue(attribute.Int64Value(3)).GetIntValue() != 3 ||
		anyValue(attribute.Float64Value(1.5)).GetDoubleValue() != 1.5 || anyValue(attribute.StringSliceValue([]string{"x"})).GetStringValue() == "" {
		t.Fatal("attribute values")
	}
	sm := rm.ScopeMetrics[0]
	if sm.Scope.Name != ScopeName || len(sm.Metrics) != 3 {
		t.Fatalf("scope = %v", sm)
	}
	ts := sm.Metrics[0]
	got := map[string]string{}
	for _, kv := range ts.Metadata {
		got[kv.Key] = kv.Value.GetStringValue()
	}
	want := map[string]string{"qits.series-limit": "2", "qits.series-ttl": "15m", "qits.chart": "pie", "qits.chart.levels": "database,table"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("metadata %s = %q, want %q", k, got[k], v)
		}
	}
	if ts.Metadata[0].Key != "qits.chart" {
		t.Errorf("metadata is not sorted: %v", ts.Metadata)
	}
	gp := ts.GetGauge().DataPoints
	if len(gp) != 2 || gp[0].GetAsInt() != 8192 || gp[0].TimeUnixNano != uint64(now.UnixNano()) || gp[0].Attributes[0].Key != "application" {
		t.Fatalf("gauge points = %v", gp)
	}
	s := sm.Metrics[1].GetSum()
	if s == nil || !s.IsMonotonic || s.AggregationTemporality != metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE {
		t.Fatalf("sum = %v", sm.Metrics[1])
	}
	if s.DataPoints[0].StartTimeUnixNano != uint64(start.UnixNano()) || s.DataPoints[1].StartTimeUnixNano != 0 {
		t.Fatalf("sum starts = %v", s.DataPoints)
	}
	if sm.Metrics[1].Metadata != nil {
		t.Fatal("a metric without metadata sends some")
	}
	if v := sm.Metrics[2].GetGauge().DataPoints[0].GetAsDouble(); v != 0.25 {
		t.Fatalf("double = %v", v)
	}
}

func TestEncodeIsDeterministic(t *testing.T) {
	now := time.Unix(1, 0)
	a, err := Encode(Build(nil, []metrics.Metric{tableSize()}, now))
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		b, _ := Encode(Build(nil, []metrics.Metric{tableSize()}, now))
		if string(a) != string(b) {
			t.Fatal("two encodings differ")
		}
	}
}

func TestSendPostsProtobuf(t *testing.T) {
	var got colmetricspb.ExportMetricsServiceRequest
	var contentType, authz string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/observability/api/otel/v1/metrics" {
			http.NotFound(w, r)
			return
		}
		contentType, authz = r.Header.Get("Content-Type"), r.Header.Get("Authorization")
		body, _ := io.ReadAll(r.Body)
		if err := proto.Unmarshal(body, &got); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	t.Setenv("OTEL_SERVICE_NAME", "qits-database-service")
	s, err := New(context.Background(), Options{Endpoint: srv.URL + "/observability/api/otel/", Tokens: staticToken("tok")})
	if err != nil {
		t.Fatal(err)
	}
	if s.URL != srv.URL+"/observability/api/otel/v1/metrics" {
		t.Fatalf("url = %s", s.URL)
	}
	s.Now = func() time.Time { return time.Unix(5, 0) }
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err != nil {
		t.Fatal(err)
	}
	if contentType != ContentType {
		t.Errorf("content type = %q", contentType)
	}
	if authz != "" {
		t.Errorf("a plain http test server got the bearer: %q", authz)
	}
	if got.ResourceMetrics[0].ScopeMetrics[0].Metrics[0].Name != "qits.db.table.size" {
		t.Fatalf("got %v", &got)
	}
	found := false
	for _, kv := range got.ResourceMetrics[0].Resource.Attributes {
		if kv.Key == "service.name" && kv.Value.GetStringValue() == "qits-database-service" {
			found = true
		}
	}
	if !found {
		t.Error("the resource lacks service.name from OTEL_SERVICE_NAME")
	}
	// An empty batch sends nothing.
	contentType = ""
	if err := s.Send(context.Background(), nil); err != nil || contentType != "" {
		t.Fatalf("empty batch: %v %q", err, contentType)
	}
}

func TestSendReportsRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "quota", http.StatusTooManyRequests)
	}))
	defer srv.Close()
	s := &Sender{URL: srv.URL}
	err := s.Send(context.Background(), []metrics.Metric{tableSize()})
	if err == nil || !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("err = %v", err)
	}
	s.URL = "http://127.0.0.1:1"
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err == nil {
		t.Fatal("no error for a refused connection")
	}
	s.URL = "://bad"
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err == nil {
		t.Fatal("no error for a bad URL")
	}
}

func TestNewNeedsAnEndpoint(t *testing.T) {
	t.Setenv("QITS_TELEMETRY_ENDPOINT", "")
	t.Setenv("QITS_DOMAIN", "")
	if _, err := New(context.Background(), Options{}); !errors.Is(err, telemetry.ErrNoEndpoint) {
		t.Fatalf("err = %v", err)
	}
	t.Setenv("QITS_DOMAIN", "example.test")
	s, err := New(context.Background(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s.URL != "https://observability.qits.example.test/observability/api/otel/v1/metrics" {
		t.Fatalf("url = %s", s.URL)
	}
	if s.Client.Timeout != 10*time.Second {
		t.Fatalf("timeout = %v", s.Client.Timeout)
	}
}

type recorder struct {
	req *http.Request
	err error
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.req = req
	if r.err != nil {
		return nil, r.err
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func TestBearerOnlyForPlatformHosts(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	rec := &recorder{}
	s, err := New(context.Background(), Options{Tokens: staticToken("tok"), Base: rec})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err != nil {
		t.Fatal(err)
	}
	if got := rec.req.Header.Get("Authorization"); got != "Bearer tok" {
		t.Fatalf("platform host got %q", got)
	}
	s.URL = "https://elsewhere.test/v1/metrics"
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err != nil {
		t.Fatal(err)
	}
	if got := rec.req.Header.Get("Authorization"); got != "" {
		t.Fatalf("a foreign host got %q", got)
	}
}

func TestBearerFailureStopsTheRequest(t *testing.T) {
	t.Setenv("QITS_DOMAIN", "example.test")
	rec := &recorder{}
	s, err := New(context.Background(), Options{Tokens: failingToken{}, Base: rec})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Send(context.Background(), []metrics.Metric{tableSize()}); err == nil || !strings.Contains(err.Error(), "no bearer") {
		t.Fatalf("err = %v", err)
	}
	if rec.req != nil {
		t.Fatal("the request went out without a bearer")
	}
}

func TestRedirectDropsBearer(t *testing.T) {
	mk := func(raw string) *http.Request {
		r, _ := http.NewRequest(http.MethodPost, raw, nil)
		r.Header.Set("Authorization", "Bearer x")
		return r
	}
	same := mk("https://a.test/y")
	if err := dropBearerOnRedirect(same, []*http.Request{mk("https://a.test/x")}); err != nil || same.Header.Get("Authorization") == "" {
		t.Fatal("same origin lost the bearer")
	}
	other := mk("https://b.test/y")
	if err := dropBearerOnRedirect(other, []*http.Request{mk("https://a.test/x")}); err != nil || other.Header.Get("Authorization") != "" {
		t.Fatal("another origin kept the bearer")
	}
	via := make([]*http.Request, 10)
	for i := range via {
		via[i] = mk("https://a.test/x")
	}
	if err := dropBearerOnRedirect(mk("https://a.test/z"), via); err == nil {
		t.Fatal("no stop after 10 redirects")
	}
}
