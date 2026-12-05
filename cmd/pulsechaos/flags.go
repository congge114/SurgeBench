package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net/textproto"
	"path/filepath"
	"strings"
	"time"

	"github.com/yourname/pulsechaos/internal/config"
	"github.com/yourname/pulsechaos/internal/engine"
)

func parseFlags(args []string, stderr io.Writer) (config.BenchmarkConfig, bool, error) {
	fs := flag.NewFlagSet("pulsechaos", flag.ContinueOnError)
	fs.SetOutput(stderr)

	overrides := config.Defaults()
	load := fs.String("config", "", "YAML or JSON config file")
	showVersion := fs.Bool("version", false, "print version and exit")
	mode := fs.String("mode", string(overrides.Load.Mode), "load mode: constant, ramp-up, or spike")
	noWeb := fs.Bool("no-web", false, "disable the web dashboard")
	fs.StringVar(&overrides.Target.URL, "url", "", "target HTTP or HTTPS URL")
	fs.StringVar(&overrides.Target.Method, "method", overrides.Target.Method, "HTTP method")
	fs.StringVar(&overrides.Target.Body, "body", "", "request body")
	fs.BoolVar(&overrides.Target.InsecureSkipTLS, "insecure-skip-tls", false, "skip target TLS certificate verification")
	fs.DurationVar((*time.Duration)(&overrides.Target.RequestTimeout), "request-timeout", 0, "timeout for each request (default 30s)")
	fs.IntVar(&overrides.Load.VUs, "vus", overrides.Load.VUs, "initial virtual users")
	fs.DurationVar((*time.Duration)(&overrides.Load.Duration), "duration", 0, "run duration (default 10s or sum of stages)")
	fs.DurationVar((*time.Duration)(&overrides.Load.GracePeriod), "grace-period", 0, "time to drain in-flight requests (default 2s)")
	fs.StringVar(&overrides.DataPool.CSVFile, "csv", "", "path to CSV data pool")
	fs.BoolVar(&overrides.Chaos.Enabled, "chaos", false, "enable or disable chaos")
	fs.Float64Var(&overrides.Chaos.DropRate, "chaos-drop", 0, "chaos drop probability in [0,1]")
	fs.Float64Var(&overrides.Chaos.FuzzRate, "chaos-fuzz", 0, "chaos fuzz probability in [0,1]")
	fs.DurationVar((*time.Duration)(&overrides.Chaos.JitterMean), "chaos-jitter", 0, "mean chaos jitter")
	fs.DurationVar((*time.Duration)(&overrides.Chaos.JitterStdDev), "chaos-jitter-stddev", 0, "standard deviation of chaos jitter")
	fs.Int64Var(&overrides.Chaos.RandomSeed, "chaos-seed", 0, "chaos random seed")
	fs.BoolVar(&overrides.Telemetry.Enabled, "web", overrides.Telemetry.Enabled, "serve the local web dashboard")
	fs.StringVar(&overrides.Telemetry.Addr, "listen", overrides.Telemetry.Addr, "dashboard listen address")
	fs.StringVar(&overrides.Report.OutputDir, "out", overrides.Report.OutputDir, "report output directory")
	overrides.Target.Headers = make(map[string]string)
	fs.Func("header", "request header Name: Value (repeatable)", func(raw string) error {
		name, value, ok := strings.Cut(raw, ":")
		name = textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(name))
		if !ok || name == "" {
			return errors.New("header requires Name: Value")
		}
		overrides.Target.Headers[name] = strings.TrimSpace(value)
		return nil
	})

	if err := fs.Parse(args); err != nil {
		return config.BenchmarkConfig{}, false, err
	}
	if fs.NArg() > 0 {
		return config.BenchmarkConfig{}, false, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *showVersion {
		return config.BenchmarkConfig{}, true, nil
	}

	cfg := config.Defaults()
	if *load != "" {
		var err error
		if cfg, err = config.Load(*load); err != nil {
			return config.BenchmarkConfig{}, false, err
		}
	}

	explicitChaos, positiveDisturbance := false, false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "url":
			cfg.Target.URL = overrides.Target.URL
		case "method":
			cfg.Target.Method = overrides.Target.Method
		case "body":
			cfg.Target.Body = overrides.Target.Body
		case "header":
			headers := maps.Clone(cfg.Target.Headers)
			if headers == nil {
				headers = make(map[string]string, len(overrides.Target.Headers))
			}
			for name, value := range overrides.Target.Headers {
				for existing := range headers {
					if strings.EqualFold(existing, name) {
						delete(headers, existing)
					}
				}
				headers[name] = value
			}
			cfg.Target.Headers = headers
		case "insecure-skip-tls":
			cfg.Target.InsecureSkipTLS = overrides.Target.InsecureSkipTLS
		case "request-timeout":
			cfg.Target.RequestTimeout = overrides.Target.RequestTimeout
		case "mode":
			cfg.Load.Mode = engine.LoadMode(*mode)
		case "vus":
			cfg.Load.VUs = overrides.Load.VUs
		case "duration":
			cfg.Load.Duration = overrides.Load.Duration
		case "grace-period":
			cfg.Load.GracePeriod = overrides.Load.GracePeriod
		case "csv":
			cfg.DataPool.CSVFile = overrides.DataPool.CSVFile
			if cfg.DataPool.CSVFile != "" {
				cfg.DataPool.CSVFile = filepath.Clean(cfg.DataPool.CSVFile)
			}
		case "chaos":
			cfg.Chaos.Enabled = overrides.Chaos.Enabled
			explicitChaos = true
		case "chaos-drop":
			cfg.Chaos.DropRate = overrides.Chaos.DropRate
			positiveDisturbance = positiveDisturbance || cfg.Chaos.DropRate > 0
		case "chaos-fuzz":
			cfg.Chaos.FuzzRate = overrides.Chaos.FuzzRate
			positiveDisturbance = positiveDisturbance || cfg.Chaos.FuzzRate > 0
		case "chaos-jitter":
			cfg.Chaos.JitterMean = overrides.Chaos.JitterMean
			positiveDisturbance = positiveDisturbance || cfg.Chaos.JitterMean > 0
		case "chaos-jitter-stddev":
			cfg.Chaos.JitterStdDev = overrides.Chaos.JitterStdDev
			positiveDisturbance = positiveDisturbance || cfg.Chaos.JitterStdDev > 0
		case "chaos-seed":
			cfg.Chaos.RandomSeed = overrides.Chaos.RandomSeed
		case "web":
			cfg.Telemetry.Enabled = overrides.Telemetry.Enabled
		case "listen":
			cfg.Telemetry.Addr = overrides.Telemetry.Addr
		case "out":
			cfg.Report.OutputDir = overrides.Report.OutputDir
		}
	})
	if !explicitChaos && positiveDisturbance {
		cfg.Chaos.Enabled = true
	}
	if *noWeb {
		cfg.Telemetry.Enabled = false
	}
	return cfg, false, nil
}
