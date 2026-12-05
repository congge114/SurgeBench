package metrics

import (
	"encoding/json"
	"math"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSnapshotJSON(t *testing.T) {
	snapshot := WindowSnapshot{
		EventID: 7, Timestamp: time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC),
		ElapsedSec: 2, ActiveVUs: 3, WindowQPS: 4, TotalRequests: 16,
		SuccessRate: 0.5, ThroughputMBps: 1.5,
		WindowLatency: LatencyPercentiles{Min: 1, Mean: 3, P50: 4, P90: 5, P95: 6, P99: 7, P999: 8, Max: 9},
		StatusCodes:   map[int]uint64{200: 6, 302: 2},
		ErrorBreakdown: map[ErrorCategory]uint64{
			ErrTimeout: 1, ErrConnRefused: 1, ErrEOF: 1, ErrDNS: 1,
			ErrTLS: 1, ErrChaosDropped: 2, ErrOther: 1,
		},
		ChaosCount: 2, Finished: true,
	}
	if ErrNone != "" {
		t.Fatalf("ErrNone = %q, want empty string", ErrNone)
	}
	encoded, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	const expected = `{
		"event_id": 7, "timestamp": "2026-12-04T00:00:00Z", "elapsed_sec": 2,
		"active_vus": 3, "window_qps": 4, "total_requests": 16, "success_rate": 0.5,
		"throughput_mbps": 1.5,
		"window_latency": {"min_ms": 1, "mean_ms": 3, "p50_ms": 4, "p90_ms": 5, "p95_ms": 6, "p99_ms": 7, "p999_ms": 8, "max_ms": 9},
		"global_latency": {"min_ms": 0, "mean_ms": 0, "p50_ms": 0, "p90_ms": 0, "p95_ms": 0, "p99_ms": 0, "p999_ms": 0, "max_ms": 0},
		"status_codes": {"200": 6, "302": 2},
		"error_breakdown": {"timeout": 1, "conn_refused": 1, "eof_reset": 1, "dns_error": 1, "tls_error": 1, "chaos_dropped": 2, "other": 1},
		"chaos_count": 2, "finished": true
	}`
	var got, want any
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(expected), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot JSON = %s, want %s", encoded, expected)
	}
}

func TestSuccessRateIncludesRedirectsWithoutErrors(t *testing.T) {
	collector := NewShardedCollector()
	for _, status := range []int{199, 200, 299, 300, 399, 400} {
		collector.Record(0, RequestMetric{StatusCode: status})
	}
	collector.Record(0, RequestMetric{StatusCode: 302, ErrorCat: ErrEOF})
	snapshot := collector.Snapshot(0, false)
	if snapshot.SuccessRate != 4.0/7 || snapshot.ErrorBreakdown[ErrEOF] != 1 {
		t.Fatalf("expected four successes and one transport error: %+v", snapshot)
	}
}

func TestExactSlidingWindow(t *testing.T) {
	start := time.Unix(1700000000, 0)
	now := start
	collector := newShardedCollector(func() time.Time { return now })
	if got, want := len(collector.shards), 2*runtime.GOMAXPROCS(0); got != want {
		t.Fatalf("shards = %d, want %d", got, want)
	}
	empty := collector.Snapshot(0, false)
	if empty.WindowQPS != 0 || empty.WindowLatency != (LatencyPercentiles{}) {
		t.Fatalf("nonempty initial snapshot: %+v", empty)
	}

	record := func(worker int, offset time.Duration, latency time.Duration, status int, category ErrorCategory) {
		now = start.Add(offset)
		collector.Record(worker, RequestMetric{
			Timestamp: now.UnixNano(), LatencyNs: latency.Nanoseconds(), StatusCode: status,
			ErrorCat: category, ChaosInjected: category == ErrChaosDropped,
			BytesSent: 100, BytesRecv: 900,
		})
	}
	record(0, 249*time.Millisecond, 10*time.Millisecond, 200, ErrNone)
	record(1, 250*time.Millisecond, 20*time.Millisecond, 200, ErrNone)
	record(2, 251*time.Millisecond, 30*time.Millisecond, 200, ErrNone)
	record(0, 650*time.Millisecond, 40*time.Millisecond, 503, ErrNone)
	record(1, 1100*time.Millisecond, 50*time.Millisecond, 0, ErrChaosDropped)
	now = start.Add(1250 * time.Millisecond)

	snapshot := collector.Snapshot(3, false)
	if snapshot.EventID != 2 || snapshot.Timestamp != now || snapshot.ElapsedSec != 1.25 ||
		snapshot.ActiveVUs != 3 || snapshot.Finished || snapshot.TotalRequests != 5 {
		t.Fatalf("snapshot metadata: %+v", snapshot)
	}
	if snapshot.WindowQPS != 3 || math.Abs(snapshot.ThroughputMBps-0.003) > 1e-9 || snapshot.SuccessRate != 0.6 {
		t.Fatalf("window rates or cumulative success: %+v", snapshot)
	}
	if snapshot.StatusCodes[200] != 3 || snapshot.StatusCodes[503] != 1 ||
		snapshot.ErrorBreakdown[ErrChaosDropped] != 1 || snapshot.ChaosCount != 1 {
		t.Fatalf("outcome counts: %+v", snapshot)
	}
	latency := snapshot.WindowLatency
	if latency.Min < 29.9 || latency.Min > 30.1 || math.Abs(latency.Mean-40) > 0.1 ||
		math.Abs(latency.P50-40) > 0.1 || math.Abs(latency.P90-50) > 0.1 ||
		math.Abs(latency.P95-50) > 0.1 || math.Abs(latency.P99-50) > 0.1 ||
		math.Abs(latency.P999-50) > 0.1 || math.Abs(latency.Max-50) > 0.1 {
		t.Fatalf("window percentiles: %+v", latency)
	}
	if math.Abs(snapshot.GlobalLatency.Min-10) > 0.1 || math.Abs(snapshot.GlobalLatency.Mean-30) > 0.1 {
		t.Fatalf("global percentiles: %+v", snapshot.GlobalLatency)
	}

	snapshot.StatusCodes[200] = 99
	snapshot.ErrorBreakdown[ErrChaosDropped] = 99
	repeated := collector.Snapshot(0, false)
	if repeated.WindowQPS != 3 || repeated.TotalRequests != 5 ||
		repeated.StatusCodes[200] != 3 || repeated.ErrorBreakdown[ErrChaosDropped] != 1 {
		t.Fatalf("repeated snapshot or map isolation: %+v", repeated)
	}

	record(1, 1300*time.Millisecond, 60*time.Millisecond, 201, ErrNone)
	if next := collector.Snapshot(1, false); next.WindowQPS != 3 || next.TotalRequests != 6 {
		t.Fatalf("record after same-bucket snapshot: %+v", next)
	}
	now = start.Add(2300 * time.Millisecond)
	final := collector.Snapshot(0, true)
	if !final.Finished || final.WindowQPS != 0 || final.ThroughputMBps != 0 ||
		final.WindowLatency != (LatencyPercentiles{}) || final.TotalRequests != 6 {
		t.Fatalf("expired window or reset global count: %+v", final)
	}
}

func TestLatencyClampsAndStartupRates(t *testing.T) {
	start := time.Unix(1700000000, 0)
	now := start
	collector := newShardedCollector(func() time.Time { return now })
	collector.Record(0, RequestMetric{LatencyNs: -1, StatusCode: 200, BytesRecv: 500_000})
	collector.Record(0, RequestMetric{LatencyNs: int64(2 * time.Minute), StatusCode: 200, BytesSent: 500_000})
	now = start.Add(500 * time.Millisecond)
	snapshot := collector.Snapshot(0, false)
	if snapshot.WindowQPS != 4 || snapshot.ThroughputMBps != 2 ||
		snapshot.WindowLatency.Min != 0.001 || snapshot.WindowLatency.Max != 60_000 {
		t.Fatalf("startup rates or latency clamp: %+v", snapshot)
	}
}

func TestConcurrentRecordsAndSnapshots(t *testing.T) {
	collector := NewShardedCollector()
	const workers, perWorker, readers = 12, 250, 3
	start := make(chan struct{})
	var pending sync.WaitGroup
	for id := 0; id < workers; id++ {
		pending.Add(1)
		go func() {
			defer pending.Done()
			<-start
			for j := 0; j < perWorker; j++ {
				collector.Record(id, RequestMetric{LatencyNs: 12_000, StatusCode: 200})
			}
		}()
	}
	for range readers {
		pending.Add(1)
		go func() {
			defer pending.Done()
			<-start
			var last WindowSnapshot
			for range 5 {
				snapshot := collector.Snapshot(workers, false)
				if snapshot.EventID <= last.EventID || snapshot.TotalRequests < last.TotalRequests ||
					snapshot.TotalRequests != snapshot.StatusCodes[200] {
					t.Errorf("inconsistent snapshot: last=%+v current=%+v", last, snapshot)
				}
				last = snapshot
			}
		}()
	}
	close(start)
	pending.Wait()
	final := collector.Snapshot(0, true)
	if final.TotalRequests != workers*perWorker || final.SuccessRate != 1 || final.GlobalLatency.P999 != 0.012 {
		t.Fatalf("lost concurrent records: %+v", final)
	}
}
