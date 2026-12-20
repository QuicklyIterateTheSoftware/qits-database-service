// Package budget computes how many bytes this service's metrics take in
// qits-observability's store, with observability's own size rule, so a test
// can prove the table sizes stay readable between two table walks.
//
// qits-observability keeps the metric points of one source in a ring of
// Segments segments that together hold QuotaBytes. When the current segment
// is full, the oldest one is emptied and reused. So only Segments-1 full
// segments are sure to be there: KeptBytes. A series sent every interval is
// readable only while its newest point is in those bytes.
package budget

import (
	"time"
	"unicode/utf16"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
)

// The ring of qits-observability-goservice (RingConfig in
// internal/telemetry/ring.go): 5 MiB of metric points per source, in 10
// segments.
const (
	QuotaBytes = 5 << 20
	Segments   = 10
	// KeptBytes are the bytes sure to be kept: all segments but the one
	// being emptied.
	KeptBytes = QuotaBytes / Segments * (Segments - 1)
)

// The constants of observability's MetricPointBytes (internal/telemetry/size.go).
const (
	entryOverhead = 48
)

// Sender is what every point of a request carries besides its metric:
// the service name and the resource attributes.
type Sender struct {
	ServiceName string
	Resource    map[string]string
}

// PointBytes is the size observability counts for one point of m, the same
// as its MetricPointBytes: a fixed overhead, the name, description, unit,
// type, temporality and service name, and every attribute and resource
// attribute. All strings count two bytes per UTF-16 unit.
func PointBytes(s Sender, m metrics.Metric, p metrics.Point) int {
	size := entryOverhead
	size += text(m.Name) + text(m.Description) + text(m.Unit) + text(s.ServiceName)
	if m.Kind == metrics.Sum {
		// Sent as a monotonic, cumulative sum.
		size += text("COUNTER") + text("CUMULATIVE")
	} else {
		size += text("GAUGE")
	}
	return size + attrs(p.Attrs) + attrs(s.Resource)
}

// BatchBytes is the size of every point in batch.
func BatchBytes(s Sender, batch []metrics.Metric) int {
	total := 0
	for _, m := range batch {
		for _, p := range m.Points {
			total += PointBytes(s, m, p)
		}
	}
	return total
}

// Flow is a batch sent every Interval.
type Flow struct {
	Bytes    int
	Interval time.Duration
}

// BytesPerSecond is how fast the flows fill the ring.
func BytesPerSecond(flows ...Flow) float64 {
	rate := 0.0
	for _, f := range flows {
		rate += float64(f.Bytes) / f.Interval.Seconds()
	}
	return rate
}

// WrapTime is how long a point stays in the kept bytes when the flows fill
// the ring: KeptBytes / bytes per second.
func WrapTime(flows ...Flow) time.Duration {
	rate := BytesPerSecond(flows...)
	if rate <= 0 {
		return time.Duration(1<<63 - 1)
	}
	return time.Duration(float64(KeptBytes) / rate * float64(time.Second))
}

func attrs(m map[string]string) int {
	size := 0
	for k, v := range m {
		size += entryOverhead + text(k) + text(v)
	}
	return size
}

// text matches Java's String.length() * 2, as observability counts.
func text(s string) int {
	return 2 * len(utf16.Encode([]rune(s)))
}
