package engine

import (
	"errors"
	"fmt"
	"math"
	"time"
)

type LoadMode string

const (
	ModeConstant LoadMode = "constant"
	ModeRampUp   LoadMode = "ramp-up"
	ModeSpike    LoadMode = "spike"
)

// Stage interpolates from the previous VU count to TargetVUs over Duration.
type Stage struct {
	Duration  time.Duration
	TargetVUs int
}

const profileInterval = 100 * time.Millisecond

func (cfg Config) profile() (duration time.Duration, maxVUs int, err error) {
	maxSupported := min(math.MaxInt32, math.MaxInt/2)
	if cfg.VUs < 0 || cfg.VUs > maxSupported {
		return 0, 0, fmt.Errorf("VUs must be between 0 and %d", maxSupported)
	}
	maxVUs = cfg.VUs
	switch cfg.Mode {
	case ModeConstant:
		if cfg.Duration <= 0 || cfg.VUs == 0 {
			return 0, 0, errors.New("constant mode requires positive VUs and duration")
		}
		return cfg.Duration, maxVUs, nil
	case ModeRampUp, ModeSpike:
		if cfg.Duration < 0 {
			return 0, 0, errors.New("staged load duration must be nonnegative")
		}
		if len(cfg.Stages) == 0 {
			return 0, 0, errors.New("staged loads require at least one stage")
		}
		for i, stage := range cfg.Stages {
			if stage.Duration <= 0 || stage.Duration > time.Duration(math.MaxInt64)-duration {
				return 0, 0, fmt.Errorf("invalid duration for stage %d", i+1)
			}
			if stage.TargetVUs < 0 || stage.TargetVUs > maxSupported {
				return 0, 0, fmt.Errorf("stage %d target VUs must be between 0 and %d", i+1, maxSupported)
			}
			duration += stage.Duration
			maxVUs = max(maxVUs, stage.TargetVUs)
		}
		if maxVUs == 0 {
			return 0, 0, errors.New("load profile requires at least one VU")
		}
		if cfg.Duration > 0 {
			duration = cfg.Duration
		}
		return duration, maxVUs, nil
	default:
		return 0, 0, fmt.Errorf("unknown load mode %q", cfg.Mode)
	}
}

func (cfg Config) targetVUs(elapsed time.Duration) int {
	target := cfg.VUs
	if cfg.Mode == ModeConstant {
		return target
	}
	for _, stage := range cfg.Stages {
		if elapsed < stage.Duration {
			fraction := float64(elapsed) / float64(stage.Duration)
			return int(math.Round(float64(target) + float64(stage.TargetVUs-target)*fraction))
		}
		elapsed -= stage.Duration
		target = stage.TargetVUs
	}
	return target
}
