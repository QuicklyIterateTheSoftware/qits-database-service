package budget

import (
	"testing"
	"time"

	"qits.wohlben.eu/qits-database-service/internal/metrics"
)

// liveResource is the resource the service sent until qits-4268's fix, as
// qits-observability stored it on 2026-12-20.
var liveResource = map[string]string{
	"deployment.environment.name": "dev",
	"service.instance.id":         "dev-qits-database-service",
	"service.name":                "qits-database-service",
	"service.version":             "da1641520ceec548163256bb77539366dc3c365d",
	"telemetry.sdk.language":      "go",
	"telemetry.sdk.name":          "opentelemetry",
	"telemetry.sdk.version":       "1.46.0",
}

// The sizes below are what qits-observability's MetricPointBytes gave for
// the same live points (size_bytes in its store).
func TestPointBytesMatchesObservability(t *testing.T) {
	s := Sender{ServiceName: "qits-database-service", Resource: liveResource}
	up := metrics.Metric{Name: "qits.db.up", Description: "1 when the last sample reached Postgres, else 0.", Unit: "1", Kind: metrics.Gauge}
	up.Add(1, time.Time{})
	if got := PointBytes(s, up, up.Points[0]); got != 1042 {
		t.Errorf("up = %d, want 1042", got)
	}
	wal := metrics.Metric{Name: "qits.db.wal.records", Description: "WAL records written.", Unit: "{record}", Kind: metrics.Sum}
	wal.Add(5, time.Time{})
	if got := PointBytes(s, wal, wal.Points[0]); got != 1042 {
		t.Errorf("wal.records = %d, want 1042", got)
	}
	cp := metrics.Metric{Name: "qits.db.checkpoints", Description: "Checkpoints, timed or requested.", Unit: "{checkpoint}", Kind: metrics.Sum}
	cp.Add(1, time.Time{}, "kind", "timed")
	cp.Add(1, time.Time{}, "kind", "requested")
	if got := BatchBytes(s, []metrics.Metric{cp}); got != 2288 {
		t.Errorf("checkpoints = %d, want 2288", got)
	}
	// A character outside the BMP counts as two UTF-16 units.
	if text("é😀") != 6 || text("") != 0 {
		t.Error("text")
	}
}

func TestWrapTime(t *testing.T) {
	if KeptBytes != 4_718_592 {
		t.Fatal(KeptBytes)
	}
	// 1 MiB a minute plus 0.5 MiB every five minutes.
	f := []Flow{{Bytes: 1 << 20, Interval: time.Minute}, {Bytes: 5 << 19, Interval: 5 * time.Minute}}
	if got := BytesPerSecond(f...); got != float64(1<<20)/60+float64(5<<19)/300 {
		t.Fatal(got)
	}
	if got := WrapTime(f...); got.Round(time.Second) != 180*time.Second {
		t.Fatalf("wrap = %s", got)
	}
	if WrapTime() < 100*365*24*time.Hour {
		t.Fatal("no flow never wraps")
	}
}
