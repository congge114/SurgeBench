package chaos

import (
	"context"
	"math"
	"time"
)

func jitterDelay(mean, stddev time.Duration, normal func() float64) time.Duration {
	if stddev == 0 {
		return max(mean, 0)
	}
	delay := float64(mean) + normal()*float64(stddev)
	switch {
	case delay <= 0:
		return 0
	case delay >= float64(math.MaxInt64):
		return time.Duration(math.MaxInt64)
	default:
		return time.Duration(delay)
	}
}

func waitForJitter(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
