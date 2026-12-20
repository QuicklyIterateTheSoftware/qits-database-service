// Package metrics is the small metric model this service sends: gauges and
// cumulative sums with string attributes, plus the qits.* metadata a metric
// declares to qits-observability.
package metrics

import (
	"strconv"
	"time"
)

// Kind is how a metric's points add up.
type Kind int

const (
	// Gauge is a value at a moment.
	Gauge Kind = iota
	// Sum is a cumulative counter since Point.Start.
	Sum
)

// The metadata keys qits-observability reads from OTLP Metric.metadata.
const (
	SeriesLimitKey = "qits.series-limit"
	SeriesTTLKey   = "qits.series-ttl"
	ChartKey       = "qits.chart"
	ChartLevelsKey = "qits.chart.levels"
)

// Point is one series value.
type Point struct {
	// Attrs are the series' attributes.
	Attrs map[string]string
	// Value is the measured value.
	Value float64
	// Start is when a Sum started counting; unused for a Gauge.
	Start time.Time
}

// Metric is one named metric with its points.
type Metric struct {
	Name        string
	Description string
	Unit        string
	Kind        Kind
	// Integer sends the values as whole numbers.
	Integer bool
	// Metadata is sent in OTLP Metric.metadata, every value a string.
	Metadata map[string]string
	Points   []Point
}

// Declare sets the series limit and TTL qits-observability applies to the
// metric. A limit below one is raised to one, since observability ignores a
// limit that is not positive.
func (m *Metric) Declare(limit int, ttl time.Duration) {
	if m.Metadata == nil {
		m.Metadata = map[string]string{}
	}
	if limit < 1 {
		limit = 1
	}
	m.Metadata[SeriesLimitKey] = strconv.Itoa(limit)
	m.Metadata[SeriesTTLKey] = FormatTTL(ttl)
}

// FormatTTL writes d as a Go duration without zero parts: "15m", "90s",
// "1h30m". qits-observability reads it with time.ParseDuration.
func FormatTTL(d time.Duration) string {
	d = d.Round(time.Second)
	if d <= 0 {
		return "1s"
	}
	out := ""
	if h := d / time.Hour; h > 0 {
		out += strconv.FormatInt(int64(h), 10) + "h"
		d -= h * time.Hour
	}
	if m := d / time.Minute; m > 0 {
		out += strconv.FormatInt(int64(m), 10) + "m"
		d -= m * time.Minute
	}
	if s := d / time.Second; s > 0 {
		out += strconv.FormatInt(int64(s), 10) + "s"
	}
	return out
}

// Add appends a point with the attributes given as key, value pairs.
func (m *Metric) Add(value float64, start time.Time, kv ...string) {
	attrs := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		attrs[kv[i]] = kv[i+1]
	}
	m.Points = append(m.Points, Point{Attrs: attrs, Value: value, Start: start})
}
