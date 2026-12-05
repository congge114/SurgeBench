package report

import (
	"fmt"
	"math"

	"github.com/yourname/pulsechaos/internal/metrics"
)

type Severity string

const (
	Info     Severity = "Info"
	Warning  Severity = "Warning"
	Critical Severity = "Critical"
)

type DiagnosisItem struct {
	Severity       Severity
	Title          string
	Detail         string
	Recommendation string
}

func Diagnose(final metrics.WindowSnapshot, history []metrics.WindowSnapshot, chaosEnabled bool) []DiagnosisItem {
	var items []DiagnosisItem
	highestQPS := final.WindowQPS
	var highTailWindows int
	for _, sample := range history {
		highestQPS = max(highestQPS, sample.WindowQPS)
		if tailRatio(sample.WindowLatency) > 5 {
			highTailWindows++
		}
	}
	if ratio := tailRatio(final.GlobalLatency); ratio > 5 || highTailWindows >= 2 {
		items = append(items, DiagnosisItem{
			Warning, "High tail latency",
			fmt.Sprintf("Run-wide P99/P50 was %.2f×. %d sampled windows exceeded 5×. Peak sampled throughput was %.2f requests/s.", ratio, highTailWindows, highestQPS),
			"Compare tail spikes with GC pauses, contended locks, and upstream queue depth.",
		})
	}

	drops := min(final.TotalRequests, final.ErrorBreakdown[metrics.ErrChaosDropped])
	eligible := final.TotalRequests - drops
	failed := math.Round((1 - min(1, max(0, final.SuccessRate))) * float64(final.TotalRequests))
	nonChaosFailed := max(0, failed-float64(drops))
	var errorRate float64
	if eligible > 0 {
		errorRate = nonChaosFailed / float64(eligible)
	}
	if errorRate > 0.01 {
		items = append(items, DiagnosisItem{
			Critical, "High error rate",
			fmt.Sprintf("%.2f%% of non-dropped requests failed (%.0f of %d). Injected drops were excluded.", errorRate*100, nonChaosFailed, eligible),
			"Check service saturation, connection limits, and HTTP error responses around the load peak.",
		})
	}

	var classified uint64
	for category, count := range final.ErrorBreakdown {
		if category != metrics.ErrChaosDropped && category != metrics.ErrNone {
			classified += count
		}
	}
	timeouts := final.ErrorBreakdown[metrics.ErrTimeout]
	if classified > 0 && timeouts > classified/2 {
		items = append(items, DiagnosisItem{
			Warning, "Timeout dominance",
			fmt.Sprintf("Timeouts accounted for %d of %d classified non-chaos errors (%.2f%%).", timeouts, classified, 100*float64(timeouts)/float64(classified)),
			"Inspect request and thread pool queues, slow database queries, and downstream latency.",
		})
	}

	if chaosEnabled {
		detail := fmt.Sprintf("Chaos affected %d of %d requests, including %d injected drops.", final.ChaosCount, final.TotalRequests, drops)
		if eligible > 0 {
			detail += fmt.Sprintf(" Of requests that were allowed through, %.2f%% succeeded. This group includes both perturbed and unperturbed requests.", (1-errorRate)*100)
		}
		items = append(items, DiagnosisItem{
			Info, "Chaos resilience",
			detail,
			"Compare error rate and tail latency with a run at the same load with chaos disabled.",
		})
	}
	if len(items) == 0 {
		items = append(items, DiagnosisItem{Severity: Info, Title: "No bottleneck flagged", Detail: "The measured thresholds were not exceeded."})
	}
	return items
}

func tailRatio(latency metrics.LatencyPercentiles) float64 {
	if latency.P50 > 0 {
		return latency.P99 / latency.P50
	}
	return 0
}
