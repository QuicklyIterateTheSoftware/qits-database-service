package metrics

import (
	"testing"
	"time"
)

func TestFormatTTL(t *testing.T) {
	cases := map[time.Duration]string{
		15 * time.Minute:            "15m",
		90 * time.Second:            "1m30s",
		time.Hour + 30*time.Minute:  "1h30m",
		2*time.Hour + 5*time.Second: "2h5s",
		0:                           "1s",
		-time.Second:                "1s",
		1500 * time.Millisecond:     "2s",
	}
	for in, want := range cases {
		if got := FormatTTL(in); got != want {
			t.Errorf("FormatTTL(%v) = %q, want %q", in, got, want)
		}
		if in > time.Second {
			if back, err := time.ParseDuration(FormatTTL(in)); err != nil || back != in.Round(time.Second) {
				t.Errorf("FormatTTL(%v) does not parse back: %v %v", in, back, err)
			}
		}
	}
}

func TestDeclare(t *testing.T) {
	var m Metric
	m.Declare(0, 15*time.Minute)
	if m.Metadata[SeriesLimitKey] != "1" || m.Metadata[SeriesTTLKey] != "15m" {
		t.Fatalf("metadata = %v", m.Metadata)
	}
	m.Metadata[ChartKey] = "pie"
	m.Declare(42, time.Minute)
	if m.Metadata[SeriesLimitKey] != "42" || m.Metadata[SeriesTTLKey] != "1m" || m.Metadata[ChartKey] != "pie" {
		t.Fatalf("metadata = %v", m.Metadata)
	}
}

func TestAdd(t *testing.T) {
	var m Metric
	start := time.Unix(10, 0)
	m.Add(3, start, "database", "a", "table", "t", "odd")
	if len(m.Points) != 1 {
		t.Fatal("no point")
	}
	p := m.Points[0]
	if p.Value != 3 || !p.Start.Equal(start) || len(p.Attrs) != 2 || p.Attrs["database"] != "a" || p.Attrs["table"] != "t" {
		t.Fatalf("point = %+v", p)
	}
}
