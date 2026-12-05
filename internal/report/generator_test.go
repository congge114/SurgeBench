package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/yourname/pulsechaos/internal/metrics"
)

func TestGenerateUTF8Reports(t *testing.T) {
	final := metrics.WindowSnapshot{
		EventID: 3, Finished: true, ElapsedSec: 1.5, TotalRequests: 1000,
		SuccessRate: 0.95, ChaosCount: 60, ThroughputMBps: 4.2,
		GlobalLatency: metrics.LatencyPercentiles{P50: 10, P99: 125},
		StatusCodes:   map[int]uint64{200: 950, 503: 5},
		ErrorBreakdown: map[metrics.ErrorCategory]uint64{
			metrics.ErrTimeout: 22, metrics.ErrDNS: 3, metrics.ErrChaosDropped: 20,
		},
	}
	history := []metrics.WindowSnapshot{
		{EventID: 1, ElapsedSec: .5, WindowQPS: 600, WindowLatency: metrics.LatencyPercentiles{P99: 80}},
		{EventID: 2, ElapsedSec: 1, WindowQPS: 700, WindowLatency: metrics.LatencyPercentiles{P99: 120}},
	}
	dir := filepath.Join(t.TempDir(), "报告", "本次")
	files, err := Generate(dir, Input{
		Target: "https://example.test/接口", Final: final, History: history, ChaosEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	common := []string{"https://example.test/接口", "95.00%", "High tail latency", "High error rate",
		"Timeout dominance", "Chaos resilience", "timeout", "700.00 requests/s"}
	for _, test := range []struct {
		path, extension string
		markers         []string
	}{
		{files.HTML, ".html", []string{`<meta charset="UTF-8">`, "<style>", "<svg", `points="62.00,52.43 377.00,29.00 692.00,193.00"`}},
		{files.Markdown, ".md", []string{"# PulseChaos benchmark report", "| P99 | 125.000 ms |", "| 503 | 5 |"}},
	} {
		if filepath.Dir(test.path) != dir || filepath.Ext(test.path) != test.extension ||
			!strings.HasPrefix(filepath.Base(test.path), "report_") {
			t.Fatalf("unexpected report path %q", test.path)
		}
		data, err := os.ReadFile(test.path)
		if err != nil {
			t.Fatal(err)
		}
		if len(data) == 0 || !utf8.Valid(data) {
			t.Fatalf("%s is empty or invalid UTF-8", test.path)
		}
		for _, marker := range append(append([]string(nil), common...), test.markers...) {
			if !strings.Contains(string(data), marker) {
				t.Errorf("%s missing %q", test.path, marker)
			}
		}
	}
}

func TestDiagnosisThresholdsExcludeChaosDrops(t *testing.T) {
	final := metrics.WindowSnapshot{
		TotalRequests: 200, SuccessRate: 0.495, ChaosCount: 100,
		GlobalLatency:  metrics.LatencyPercentiles{P50: 2, P99: 10},
		ErrorBreakdown: map[metrics.ErrorCategory]uint64{metrics.ErrChaosDropped: 100},
	}
	items := Diagnose(final, nil, true)
	if len(items) != 1 || items[0].Title != "Chaos resilience" {
		t.Fatalf("thresholds should not trigger at exactly 1%% errors and 5× tail ratio: %+v", items)
	}
}
