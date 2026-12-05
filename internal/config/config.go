package config

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/yourname/pulsechaos/internal/chaos"
	"github.com/yourname/pulsechaos/internal/engine"
)

// Duration accepts quoted Go durations such as "500ms" and "1m30s".
type Duration time.Duration

func (d *Duration) UnmarshalText(text []byte) error {
	value, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	*d = Duration(value)
	return nil
}

type BenchmarkConfig struct {
	Target    TargetConfig    `yaml:"target" json:"target"`
	Load      LoadProfile     `yaml:"load" json:"load"`
	DataPool  DataPoolConfig  `yaml:"data_pool" json:"data_pool"`
	Chaos     ChaosConfig     `yaml:"chaos" json:"chaos"`
	Telemetry TelemetryConfig `yaml:"telemetry" json:"telemetry"`
	Report    ReportConfig    `yaml:"report" json:"report"`
}

type TargetConfig struct {
	URL             string            `yaml:"url" json:"url"`
	Method          string            `yaml:"method" json:"method"`
	Headers         map[string]string `yaml:"headers" json:"headers"`
	Body            string            `yaml:"body" json:"body"`
	RequestTimeout  Duration          `yaml:"request_timeout" json:"request_timeout"`
	InsecureSkipTLS bool              `yaml:"insecure_skip_tls" json:"insecure_skip_tls"`
}

type LoadProfile struct {
	Mode        engine.LoadMode `yaml:"mode" json:"mode"`
	VUs         int             `yaml:"vus" json:"vus"`
	Duration    Duration        `yaml:"duration" json:"duration"`
	Stages      []StageConfig   `yaml:"stages" json:"stages"`
	GracePeriod Duration        `yaml:"grace_period" json:"grace_period"`
}

type StageConfig struct {
	Duration  Duration `yaml:"duration" json:"duration"`
	TargetVUs int      `yaml:"target_vus" json:"target_vus"`
}

type DataPoolConfig struct {
	CSVFile string `yaml:"csv_file" json:"csv_file"`
}

type ChaosConfig struct {
	Enabled      bool     `yaml:"enabled" json:"enabled"`
	DropRate     float64  `yaml:"drop_rate" json:"drop_rate"`
	FuzzRate     float64  `yaml:"fuzz_rate" json:"fuzz_rate"`
	JitterMean   Duration `yaml:"jitter_mean" json:"jitter_mean"`
	JitterStdDev Duration `yaml:"jitter_std_dev" json:"jitter_std_dev"`
	RandomSeed   int64    `yaml:"random_seed" json:"random_seed"`
}

type TelemetryConfig struct {
	Enabled bool   `yaml:"enabled" json:"enabled"`
	Addr    string `yaml:"addr" json:"addr"`
}

type ReportConfig struct {
	OutputDir string `yaml:"output_dir" json:"output_dir"`
}

func Defaults() BenchmarkConfig {
	return BenchmarkConfig{
		Target:    TargetConfig{Method: http.MethodGet},
		Load:      LoadProfile{Mode: engine.ModeConstant, VUs: 1},
		Telemetry: TelemetryConfig{Enabled: true, Addr: "127.0.0.1:18080"},
		Report:    ReportConfig{OutputDir: "reports"},
	}
}

// MaxVUs returns the highest configured stage or initial VU count.
func (p LoadProfile) MaxVUs() int {
	maximum := p.VUs
	if p.Mode != engine.ModeConstant {
		for _, stage := range p.Stages {
			maximum = max(maximum, stage.TargetVUs)
		}
	}
	return maximum
}

func (c BenchmarkConfig) Validate() error {
	if c.Target.URL == "" {
		return errors.New("target.url is required")
	}
	// Replace placeholders for URL syntax validation. The renderer also
	// validates real CSV substitutions before the run starts.
	candidate := placeholderPattern.ReplaceAllString(c.Target.URL, "pulsechaos")
	parsed, err := url.ParseRequestURI(candidate)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return errors.New("target.url must be an absolute HTTP or HTTPS URL")
	}
	if _, err := http.NewRequest(c.Target.Method, candidate, nil); err != nil {
		return fmt.Errorf("invalid target request: %w", err)
	}
	headerNames := make(map[string]struct{}, len(c.Target.Headers))
	for key, value := range c.Target.Headers {
		if !validHeaderName(key) || !validHeaderValue(value) {
			return fmt.Errorf("invalid target header %q", key)
		}
		canonical := http.CanonicalHeaderKey(key)
		if _, exists := headerNames[canonical]; exists {
			return fmt.Errorf("duplicate target header %q", canonical)
		}
		headerNames[canonical] = struct{}{}
	}
	const maxVUs = min(math.MaxInt32, math.MaxInt/2)
	if c.Load.VUs <= 0 || c.Load.VUs > maxVUs {
		return fmt.Errorf("load.vus must be between 1 and %d", maxVUs)
	}
	if c.Load.Duration < 0 || c.Load.GracePeriod < 0 || c.Target.RequestTimeout < 0 {
		return errors.New("load duration, grace period, and request timeout must be nonnegative")
	}
	switch c.Load.Mode {
	case engine.ModeConstant:
	case engine.ModeRampUp, engine.ModeSpike:
		if len(c.Load.Stages) == 0 {
			return errors.New("staged loads require at least one stage")
		}
		var total Duration
		for i, stage := range c.Load.Stages {
			if stage.Duration <= 0 || stage.Duration > math.MaxInt64-total ||
				stage.TargetVUs < 0 || stage.TargetVUs > maxVUs {
				return fmt.Errorf("invalid duration or VU count for load stage %d", i+1)
			}
			total += stage.Duration
		}
	default:
		return fmt.Errorf("invalid load mode %q", c.Load.Mode)
	}
	if !(c.Chaos.DropRate >= 0 && c.Chaos.DropRate <= 1 && c.Chaos.FuzzRate >= 0 && c.Chaos.FuzzRate <= 1) {
		return errors.New("chaos drop_rate and fuzz_rate must be between 0 and 1")
	}
	if c.Chaos.JitterMean < 0 || c.Chaos.JitterStdDev < 0 {
		return errors.New("chaos jitter durations must be nonnegative")
	}
	if c.Telemetry.Enabled {
		_, port, err := net.SplitHostPort(c.Telemetry.Addr)
		if err != nil {
			return fmt.Errorf("invalid telemetry.addr: %w", err)
		}
		if _, err = strconv.ParseUint(port, 10, 16); err != nil {
			return errors.New("telemetry.addr requires a numeric port between 0 and 65535")
		}
	}
	if strings.TrimSpace(c.Report.OutputDir) == "" {
		return errors.New("report.output_dir must not be empty")
	}
	return nil
}

func (c BenchmarkConfig) EngineConfig() engine.Config {
	duration := time.Duration(c.Load.Duration)
	if c.Load.Mode == engine.ModeConstant && duration == 0 {
		duration = 10 * time.Second
	}
	stages := make([]engine.Stage, len(c.Load.Stages))
	for i, stage := range c.Load.Stages {
		stages[i] = engine.Stage{Duration: time.Duration(stage.Duration), TargetVUs: stage.TargetVUs}
	}
	headers := make(http.Header, len(c.Target.Headers))
	for key, value := range c.Target.Headers {
		headers.Set(key, value)
	}
	return engine.Config{
		Mode: c.Load.Mode, VUs: c.Load.VUs, Duration: duration, Stages: stages,
		URL: c.Target.URL, Method: c.Target.Method, Headers: headers, Body: []byte(c.Target.Body),
		RequestTimeout: time.Duration(c.Target.RequestTimeout), GracePeriod: time.Duration(c.Load.GracePeriod),
		InsecureSkipTLS: c.Target.InsecureSkipTLS,
		Chaos: chaos.Config{
			Enabled: c.Chaos.Enabled, DropRate: c.Chaos.DropRate, FuzzRate: c.Chaos.FuzzRate,
			JitterMean: time.Duration(c.Chaos.JitterMean), JitterStdDev: time.Duration(c.Chaos.JitterStdDev),
			RandomSeed: c.Chaos.RandomSeed,
		},
	}
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	const punctuation = "!#$%&'*+-.^`_|~"
	for _, ch := range name {
		if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'z' ||
			ch >= 'A' && ch <= 'Z' || strings.ContainsRune(punctuation, ch)) {
			return false
		}
	}
	return true
}

func validHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		b := value[i]
		if b < ' ' && b != '\t' || b == 127 {
			return false
		}
	}
	return true
}
