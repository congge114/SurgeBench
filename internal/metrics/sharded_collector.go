package metrics

import (
	"maps"
	"runtime"
	"sort"
	"sync"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
)

const (
	bucketWidth = 500 * time.Millisecond
	windowWidth = 2 * bucketWidth
	maxLatency  = 60_000_000 // microseconds
)

type windowSample struct {
	at        time.Duration
	latencyUS int64
	bytes     int64
}

type bucketPart struct {
	hist    *hdrhistogram.Histogram
	samples []windowSample
	bytes   int64
}

type bucket struct {
	index  int64
	sealed *bucketPart
	live   *bucketPart
}

type totals struct {
	requests uint64
	success  uint64
	chaos    uint64
	statuses map[int]uint64
	errors   map[ErrorCategory]uint64
}

type shard struct {
	mu        sync.Mutex
	global    *hdrhistogram.Histogram
	totals    totals
	current   *bucket
	completed [2]*bucket
}

// ShardedCollector records request attempts and provides consistent snapshots.
type ShardedCollector struct {
	shards []shard
	start  time.Time
	now    func() time.Time

	snapshotMu sync.Mutex
	eventID    uint64
	global     *hdrhistogram.Histogram
	totals     totals
}

func NewShardedCollector() *ShardedCollector {
	return newShardedCollector(time.Now)
}

func newShardedCollector(now func() time.Time) *ShardedCollector {
	return &ShardedCollector{
		shards: make([]shard, runtime.GOMAXPROCS(0)*2),
		start:  now(),
		now:    now,
		global: newHistogram(),
		totals: newTotals(),
	}
}

func newHistogram() *hdrhistogram.Histogram {
	return hdrhistogram.New(1, maxLatency, 3)
}

func newTotals() totals {
	return totals{statuses: make(map[int]uint64), errors: make(map[ErrorCategory]uint64)}
}

func (s *shard) rotate(index int64) {
	if s.current != nil && s.current.index == index {
		return
	}
	if s.current != nil {
		s.completed[s.current.index%int64(len(s.completed))] = s.current
		s.current = nil
	}
	for i, previous := range s.completed {
		if previous != nil && index-previous.index > int64(len(s.completed)) {
			s.completed[i] = nil
		}
	}
}

// Record uses the collector clock for the window so concurrent workers share
// one time base even if their completion timestamps are supplied externally.
func (c *ShardedCollector) Record(workerID int, m RequestMetric) {
	index := workerID % len(c.shards)
	if index < 0 {
		index += len(c.shards)
	}
	s := &c.shards[index]
	s.mu.Lock()
	defer s.mu.Unlock()

	at := c.now().Sub(c.start)
	bucketIndex := int64(at / bucketWidth)
	s.rotate(bucketIndex)
	if s.current == nil {
		s.current = &bucket{index: bucketIndex}
	}
	if s.current.live == nil {
		s.current.live = &bucketPart{hist: newHistogram()}
	}
	if s.global == nil {
		s.global = newHistogram()
		s.totals = newTotals()
	}

	latencyUS := min(int64(maxLatency), max(int64(1), m.LatencyNs/int64(time.Microsecond)))
	_ = s.global.RecordValue(latencyUS)
	part := s.current.live
	_ = part.hist.RecordValue(latencyUS)
	bytes := m.BytesSent + m.BytesRecv
	part.samples = append(part.samples, windowSample{at, latencyUS, bytes})
	part.bytes += bytes

	s.totals.requests++
	if m.StatusCode != 0 {
		s.totals.statuses[m.StatusCode]++
	}
	if m.ErrorCat != ErrNone {
		s.totals.errors[m.ErrorCat]++
	} else if m.StatusCode >= 200 && m.StatusCode < 400 {
		s.totals.success++
	}
	if m.ChaosInjected {
		s.totals.chaos++
	}
}

type shardView struct {
	global    *hdrhistogram.Histogram
	totals    totals
	completed [2]*bucket
	current   *bucket
	sealed    *bucketPart
	live      *bucketPart
}

// Snapshot combines histogram buckets for the interval (now-1s, now].
// Only the oldest overlapping bucket can require per-sample filtering.
func (c *ShardedCollector) Snapshot(activeVUs int32, finished bool) WindowSnapshot {
	c.snapshotMu.Lock()
	defer c.snapshotMu.Unlock()

	views := make([]shardView, len(c.shards))
	// Freeze all shards at one cut. Histogram merges and sample scans happen after unlocking.
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
	now := c.now()
	elapsed := now.Sub(c.start)
	index := int64(elapsed / bucketWidth)
	for i := range c.shards {
		s := &c.shards[i]
		s.rotate(index)
		view := &views[i]
		view.global, view.totals, view.completed = s.global, s.totals, s.completed
		s.global, s.totals = nil, totals{}
		if current := s.current; current != nil {
			view.current, view.sealed, view.live = current, current.sealed, current.live
			if current.live != nil {
				current.sealed, current.live = nil, nil
			}
		}
		s.mu.Unlock()
	}

	cutoff := elapsed - windowWidth
	window := newHistogram()
	var windowBytes int64
	for i, view := range views {
		if view.global != nil {
			c.global.Merge(view.global)
			c.totals.merge(view.totals)
		}
		for _, previous := range view.completed {
			if previous != nil {
				windowBytes += mergeWindowPart(window, cutoff, previous.index, previous.sealed)
				windowBytes += mergeWindowPart(window, cutoff, previous.index, previous.live)
			}
		}
		if view.current != nil {
			windowBytes += mergeWindowPart(window, cutoff, view.current.index, view.sealed)
			windowBytes += mergeWindowPart(window, cutoff, view.current.index, view.live)
		}
		if view.live != nil {
			// Keep one sealed part across snapshots, alongside new live records.
			// The bucket may have rotated into the completed ring since the cut.
			part := view.sealed
			if part == nil {
				part = view.live
			} else {
				part.hist.Merge(view.live.hist)
				part.samples = append(part.samples, view.live.samples...)
				part.bytes += view.live.bytes
			}
			s := &c.shards[i]
			s.mu.Lock()
			view.current.sealed = part
			s.mu.Unlock()
		}
	}

	c.eventID++
	snapshot := WindowSnapshot{
		EventID:        c.eventID,
		Timestamp:      now,
		ElapsedSec:     elapsed.Seconds(),
		ActiveVUs:      activeVUs,
		TotalRequests:  c.totals.requests,
		WindowLatency:  percentiles(window),
		GlobalLatency:  percentiles(c.global),
		StatusCodes:    maps.Clone(c.totals.statuses),
		ErrorBreakdown: maps.Clone(c.totals.errors),
		ChaosCount:     c.totals.chaos,
		Finished:       finished,
	}
	if seconds := min(elapsed, windowWidth).Seconds(); seconds > 0 {
		snapshot.WindowQPS = float64(window.TotalCount()) / seconds
		snapshot.ThroughputMBps = float64(windowBytes) / 1_000_000 / seconds
	}
	if c.totals.requests > 0 {
		snapshot.SuccessRate = float64(c.totals.success) / float64(c.totals.requests)
	}
	return snapshot
}

func mergeWindowPart(window *hdrhistogram.Histogram, cutoff time.Duration, index int64, part *bucketPart) int64 {
	if part == nil {
		return 0
	}
	start := time.Duration(index) * bucketWidth
	if cutoff-start >= bucketWidth {
		return 0
	}
	if start > cutoff {
		window.Merge(part.hist)
		return part.bytes
	}
	var bytes int64
	first := sort.Search(len(part.samples), func(i int) bool { return part.samples[i].at > cutoff })
	for _, sample := range part.samples[first:] {
		_ = window.RecordValue(sample.latencyUS)
		bytes += sample.bytes
	}
	return bytes
}

func (t *totals) merge(delta totals) {
	t.requests += delta.requests
	t.success += delta.success
	t.chaos += delta.chaos
	for code, count := range delta.statuses {
		t.statuses[code] += count
	}
	for category, count := range delta.errors {
		t.errors[category] += count
	}
}

func percentiles(h *hdrhistogram.Histogram) LatencyPercentiles {
	if h.TotalCount() == 0 {
		return LatencyPercentiles{}
	}
	milliseconds := func(microseconds float64) float64 {
		// HDR equivalence ranges can extend past the largest recorded value.
		return min(microseconds, maxLatency) / 1_000
	}
	return LatencyPercentiles{
		Min:  milliseconds(float64(h.Min())),
		Mean: milliseconds(h.Mean()),
		P50:  milliseconds(float64(h.ValueAtQuantile(50))),
		P90:  milliseconds(float64(h.ValueAtQuantile(90))),
		P95:  milliseconds(float64(h.ValueAtQuantile(95))),
		P99:  milliseconds(float64(h.ValueAtQuantile(99))),
		P999: milliseconds(float64(h.ValueAtQuantile(99.9))),
		Max:  milliseconds(float64(h.Max())),
	}
}
