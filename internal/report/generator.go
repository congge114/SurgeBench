package report

import (
	"bytes"
	"embed"
	"fmt"
	"html"
	htmltemplate "html/template"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	texttemplate "text/template"
	"time"
	"unicode/utf8"

	"github.com/yourname/pulsechaos/internal/metrics"
)

//go:embed templates/*
var templates embed.FS

var (
	htmlReport = htmltemplate.Must(htmltemplate.ParseFS(templates, "templates/report.html"))
	mdReport   = texttemplate.Must(texttemplate.New("report.md").Funcs(texttemplate.FuncMap{"cell": markdownCell}).ParseFS(templates, "templates/report.md"))
)

type Input struct {
	Target       string
	Final        metrics.WindowSnapshot
	History      []metrics.WindowSnapshot
	ChaosEnabled bool
}

type Files struct {
	HTML     string
	Markdown string
}

type row struct {
	Label, Value string
}

type trend struct {
	QPSPoints, LatencyPoints       string
	QPSX, QPSY, LatencyX, LatencyY string
	MaxQPS, MaxLatency, Start, End string
}

type view struct {
	Generated   string
	Target      string
	Summary     []row
	Percentiles []row
	StatusCodes map[int]uint64
	ErrorCounts map[metrics.ErrorCategory]uint64
	Diagnosis   []DiagnosisItem
	Trend       trend
}

// Generate renders both reports before writing UTF-8 files under outputDir.
func Generate(outputDir string, input Input) (Files, error) {
	now := time.Now()
	data := reportView(input, now)
	var htmlBuf, mdBuf bytes.Buffer
	if err := htmlReport.Execute(&htmlBuf, data); err != nil {
		return Files{}, fmt.Errorf("render HTML report: %w", err)
	}
	if err := mdReport.Execute(&mdBuf, data); err != nil {
		return Files{}, fmt.Errorf("render Markdown report: %w", err)
	}
	if !utf8.Valid(htmlBuf.Bytes()) || !utf8.Valid(mdBuf.Bytes()) {
		return Files{}, fmt.Errorf("report data must encode as valid UTF-8")
	}

	outputDir = filepath.Clean(outputDir)
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return Files{}, err
	}
	base := "report_" + now.Format("20060102_150405.000000000")
	files := Files{
		HTML:     filepath.Join(outputDir, base+".html"),
		Markdown: filepath.Join(outputDir, base+".md"),
	}
	if err := os.WriteFile(files.HTML, htmlBuf.Bytes(), 0o644); err != nil {
		return Files{}, err
	}
	if err := os.WriteFile(files.Markdown, mdBuf.Bytes(), 0o644); err != nil {
		return Files{HTML: files.HTML}, err
	}
	return files, nil
}

func reportView(input Input, now time.Time) view {
	final := input.Final
	lat := final.GlobalLatency
	ms := func(value float64) string { return fmt.Sprintf("%.3f ms", value) }
	return view{
		Generated: now.Format(time.RFC3339),
		Target:    input.Target,
		Summary: []row{
			{"Elapsed", fmt.Sprintf("%.2f s", final.ElapsedSec)},
			{"Total requests", strconv.FormatUint(final.TotalRequests, 10)},
			{"Success rate", fmt.Sprintf("%.2f%%", final.SuccessRate*100)},
			{"Average QPS", fmt.Sprintf("%.2f", averageQPS(final))},
			{"Final window throughput", fmt.Sprintf("%.2f MB/s", final.ThroughputMBps)},
			{"Chaos injected", strconv.FormatUint(final.ChaosCount, 10)},
		},
		Percentiles: []row{
			{"Min", ms(lat.Min)}, {"Mean", ms(lat.Mean)}, {"P50", ms(lat.P50)},
			{"P90", ms(lat.P90)}, {"P95", ms(lat.P95)}, {"P99", ms(lat.P99)},
			{"P99.9", ms(lat.P999)}, {"Max", ms(lat.Max)},
		},
		StatusCodes: final.StatusCodes,
		ErrorCounts: final.ErrorBreakdown,
		Diagnosis:   Diagnose(final, input.History, input.ChaosEnabled),
		Trend:       chartTrend(input.History, final),
	}
}

func averageQPS(sample metrics.WindowSnapshot) float64 {
	if sample.ElapsedSec > 0 {
		return float64(sample.TotalRequests) / sample.ElapsedSec
	}
	return 0
}

func chartTrend(history []metrics.WindowSnapshot, final metrics.WindowSnapshot) trend {
	samples := history
	if len(samples) == 0 || samples[len(samples)-1].EventID != final.EventID ||
		!samples[len(samples)-1].Timestamp.Equal(final.Timestamp) {
		samples = append(append([]metrics.WindowSnapshot(nil), history...), final)
	}
	var maxQPS, maxLatency float64
	begin, end := final.ElapsedSec, final.ElapsedSec
	for _, sample := range samples {
		maxQPS = max(maxQPS, sample.WindowQPS)
		maxLatency = max(maxLatency, sample.WindowLatency.P99)
		begin = min(begin, sample.ElapsedSec)
		end = max(end, sample.ElapsedSec)
	}
	maxQPS = max(1, math.Ceil(maxQPS))
	maxLatency = max(1, math.Ceil(maxLatency))
	var qps, latency strings.Builder
	graph := trend{
		MaxQPS: fmt.Sprintf("%.0f QPS", maxQPS), MaxLatency: fmt.Sprintf("%.0f ms", maxLatency),
		Start: fmt.Sprintf("%.1fs", begin), End: fmt.Sprintf("%.1fs", end),
	}
	for _, sample := range samples {
		x := 62.0
		if end > begin {
			x += 630 * (sample.ElapsedSec - begin) / (end - begin)
		}
		qpsY := 193 - 164*sample.WindowQPS/maxQPS
		latencyY := 193 - 164*sample.WindowLatency.P99/maxLatency
		fmt.Fprintf(&qps, "%.2f,%.2f ", x, qpsY)
		fmt.Fprintf(&latency, "%.2f,%.2f ", x, latencyY)
		graph.QPSX, graph.QPSY = fmt.Sprintf("%.2f", x), fmt.Sprintf("%.2f", qpsY)
		graph.LatencyX, graph.LatencyY = graph.QPSX, fmt.Sprintf("%.2f", latencyY)
	}
	graph.QPSPoints, graph.LatencyPoints = strings.TrimSpace(qps.String()), strings.TrimSpace(latency.String())
	return graph
}

var markdownEscapes = strings.NewReplacer(
	"\\", "\\\\", "|", "\\|", "*", "\\*", "_", "\\_",
	"[", "\\[", "]", "\\]", "`", "\\`", "\n", " ", "\r", " ",
)

func markdownCell(value string) string {
	return markdownEscapes.Replace(html.EscapeString(value))
}
