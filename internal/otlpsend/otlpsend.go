// Package otlpsend sends this service's database metrics to qits-observability
// as one OTLP/HTTP protobuf request per batch.
//
// The Go OTel SDK cannot set OTLP Metric.metadata, where a sender declares its
// series limit, series TTL and chart (qits-4268). So this package builds the
// ExportMetricsServiceRequest itself. It uses the address, the resource and
// the bearer rule of qits-integrations-golib/telemetry, so the metrics arrive
// as the same source as the service's own runtime metrics.
package otlpsend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
	"qits.wohlben.eu/qits-integrations-golib/telemetry"
)

// ScopeName names the instrumentation scope of every metric sent here.
const ScopeName = "qits-database-service"

// ContentType is the media type of an OTLP/HTTP protobuf request.
const ContentType = "application/x-protobuf"

// TokenSource gives the bearer for each request. auth.ClientCredentials is one.
type TokenSource = telemetry.TokenSource

// Sender posts metric batches to <endpoint>/v1/metrics.
type Sender struct {
	// URL is the full metrics address, <endpoint>/v1/metrics.
	URL string
	// Client sends the request; it adds the bearer.
	Client *http.Client
	// Resource describes this service, as the telemetry package sends it.
	Resource *resourcepb.Resource
	// Now gives the time of each point; time.Now when nil.
	Now func() time.Time
}

// Options for New. The zero value reads everything as telemetry.Setup does.
type Options struct {
	// Endpoint is the OTLP base; telemetry.Endpoint() when empty.
	Endpoint string
	// Tokens supplies the bearer. With nil, requests go without one.
	Tokens TokenSource
	// Timeout of one request; 10 seconds when zero, as in telemetry.Setup.
	Timeout time.Duration
	// Base is the transport under the bearer; http.DefaultTransport when nil.
	Base http.RoundTripper
}

// New builds a Sender with telemetry's endpoint, resource and bearer rule. It
// returns telemetry.ErrNoEndpoint when no endpoint is known.
func New(ctx context.Context, opts Options) (*Sender, error) {
	endpoint := opts.Endpoint
	if endpoint == "" {
		endpoint = telemetry.Endpoint()
	}
	if endpoint == "" {
		return nil, telemetry.ErrNoEndpoint
	}
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	res, err := resource.New(ctx, resource.WithFromEnv(), resource.WithTelemetrySDK())
	if err != nil && res == nil {
		return nil, fmt.Errorf("otlpsend: resource: %w", err)
	}
	return &Sender{
		URL: strings.TrimRight(endpoint, "/") + "/v1/metrics",
		Client: &http.Client{
			Timeout:       timeout,
			Transport:     &bearer{base: opts.Base, tokens: opts.Tokens},
			CheckRedirect: dropBearerOnRedirect,
		},
		Resource: Resource(res.Attributes()),
	}, nil
}

// SourceAttributes are the only resource attributes sent: the ones
// qits-observability reads to choose the source (telemetry.KeyFor there).
// It stores the resource attributes with every point and counts their bytes
// against the source's 5 MiB, so the rest (version, instance, SDK) would
// cost about 700 bytes per point, more than the point itself.
var SourceAttributes = []string{"service.name", "qits.repository.id", "qits.workspace.id"}

// Resource turns the source attributes among attrs into their OTLP form.
func Resource(attrs []attribute.KeyValue) *resourcepb.Resource {
	out := &resourcepb.Resource{}
	for _, kv := range attrs {
		if !slices.Contains(SourceAttributes, string(kv.Key)) {
			continue
		}
		out.Attributes = append(out.Attributes, &commonpb.KeyValue{Key: string(kv.Key), Value: anyValue(kv.Value)})
	}
	return out
}

func anyValue(v attribute.Value) *commonpb.AnyValue {
	switch v.Type() {
	case attribute.BOOL:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v.AsBool()}}
	case attribute.INT64:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v.AsInt64()}}
	case attribute.FLOAT64:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: v.AsFloat64()}}
	default:
		return stringValue(v.Emit())
	}
}

func stringValue(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

// Build is the request for a batch, every point stamped with now. Attributes
// and metadata are sorted by key, so the same batch always encodes the same.
func Build(res *resourcepb.Resource, batch []metrics.Metric, now time.Time) *colmetricspb.ExportMetricsServiceRequest {
	scope := &metricspb.ScopeMetrics{Scope: &commonpb.InstrumentationScope{Name: ScopeName}}
	stamp := uint64(now.UnixNano())
	for _, m := range batch {
		out := &metricspb.Metric{Name: m.Name, Description: m.Description, Unit: m.Unit, Metadata: keyValues(m.Metadata)}
		points := make([]*metricspb.NumberDataPoint, 0, len(m.Points))
		for _, p := range m.Points {
			dp := &metricspb.NumberDataPoint{Attributes: keyValues(p.Attrs), TimeUnixNano: stamp}
			if m.Integer {
				dp.Value = &metricspb.NumberDataPoint_AsInt{AsInt: int64(math.Round(p.Value))}
			} else {
				dp.Value = &metricspb.NumberDataPoint_AsDouble{AsDouble: p.Value}
			}
			if m.Kind == metrics.Sum && !p.Start.IsZero() {
				dp.StartTimeUnixNano = uint64(p.Start.UnixNano())
			}
			points = append(points, dp)
		}
		if m.Kind == metrics.Sum {
			out.Data = &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				DataPoints:             points,
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
			}}
		} else {
			out.Data = &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}
		}
		scope.Metrics = append(scope.Metrics, out)
	}
	return &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{Resource: res, ScopeMetrics: []*metricspb.ScopeMetrics{scope}}},
	}
}

func keyValues(m map[string]string) []*commonpb.KeyValue {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*commonpb.KeyValue, 0, len(keys))
	for _, k := range keys {
		out = append(out, &commonpb.KeyValue{Key: k, Value: stringValue(m[k])})
	}
	return out
}

// Encode is the request's protobuf bytes, deterministic for the same request.
func Encode(req *colmetricspb.ExportMetricsServiceRequest) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(req)
}

// Send posts the batch. An empty batch sends nothing.
func (s *Sender) Send(ctx context.Context, batch []metrics.Metric) error {
	if len(batch) == 0 {
		return nil
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	body, err := Encode(Build(s.Resource, batch, now()))
	if err != nil {
		return fmt.Errorf("otlpsend: encode: %w", err)
	}
	return s.post(ctx, body)
}

// post sends one encoded request.
func (s *Sender) post(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("otlpsend: %w", err)
	}
	req.Header.Set("Content-Type", ContentType)
	client := s.Client
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("otlpsend: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		snippet, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return fmt.Errorf("otlpsend: qits-observability answered %d: %s", res.StatusCode, strings.TrimSpace(string(snippet)))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	return nil
}

// bearer adds the service's bearer where telemetry.BearerAllowed admits the
// destination, the rule the telemetry exporters follow.
type bearer struct {
	base   http.RoundTripper
	tokens TokenSource
}

func (b *bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	base := b.base
	if base == nil {
		base = http.DefaultTransport
	}
	if b.tokens == nil || r.Response != nil || !telemetry.BearerAllowed(r.URL, "", nil) {
		return base.RoundTrip(r)
	}
	tok, err := b.tokens.Token(r.Context())
	if err != nil {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, fmt.Errorf("otlpsend: no bearer for the export: %w", err)
	}
	req := r.Clone(r.Context())
	req.Header.Set("Authorization", "Bearer "+tok)
	return base.RoundTrip(req)
}

// dropBearerOnRedirect never carries the bearer to another origin.
func dropBearerOnRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	prev := via[len(via)-1].URL
	if !strings.EqualFold(prev.Scheme, req.URL.Scheme) || !strings.EqualFold(prev.Host, req.URL.Host) {
		req.Header.Del("Authorization")
	}
	return nil
}
