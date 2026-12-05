package metrics

import "time"

// ErrorCategory identifies the outcome of a failed request.
type ErrorCategory string

const (
	ErrNone         ErrorCategory = ""
	ErrTimeout      ErrorCategory = "timeout"
	ErrConnRefused  ErrorCategory = "conn_refused"
	ErrEOF          ErrorCategory = "eof_reset"
	ErrDNS          ErrorCategory = "dns_error"
	ErrTLS          ErrorCategory = "tls_error"
	ErrChaosDropped ErrorCategory = "chaos_dropped"
	ErrOther        ErrorCategory = "other"
)

// RequestMetric describes a completed request attempt. Timestamp is Unix nanoseconds.
type RequestMetric struct {
	Timestamp     int64
	LatencyNs     int64
	StatusCode    int
	BytesSent     int64
	BytesRecv     int64
	ErrorCat      ErrorCategory
	ChaosInjected bool
}

// LatencyPercentiles reports latency in milliseconds.
type LatencyPercentiles struct {
	Min  float64 `json:"min_ms"`
	Mean float64 `json:"mean_ms"`
	P50  float64 `json:"p50_ms"`
	P90  float64 `json:"p90_ms"`
	P95  float64 `json:"p95_ms"`
	P99  float64 `json:"p99_ms"`
	P999 float64 `json:"p999_ms"`
	Max  float64 `json:"max_ms"`
}

// WindowSnapshot combines rolling rates with cumulative totals.
type WindowSnapshot struct {
	EventID        uint64                   `json:"event_id"`
	Timestamp      time.Time                `json:"timestamp"`
	ElapsedSec     float64                  `json:"elapsed_sec"`
	ActiveVUs      int32                    `json:"active_vus"`
	WindowQPS      float64                  `json:"window_qps"`
	TotalRequests  uint64                   `json:"total_requests"`
	SuccessRate    float64                  `json:"success_rate"`
	ThroughputMBps float64                  `json:"throughput_mbps"`
	WindowLatency  LatencyPercentiles       `json:"window_latency"`
	GlobalLatency  LatencyPercentiles       `json:"global_latency"`
	StatusCodes    map[int]uint64           `json:"status_codes"`
	ErrorBreakdown map[ErrorCategory]uint64 `json:"error_breakdown"`
	ChaosCount     uint64                   `json:"chaos_count"`
	Finished       bool                     `json:"finished"`
}
