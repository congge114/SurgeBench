package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/yourname/pulsechaos/internal/config"
	"github.com/yourname/pulsechaos/internal/engine"
	"github.com/yourname/pulsechaos/internal/metrics"
	"github.com/yourname/pulsechaos/internal/report"
	"github.com/yourname/pulsechaos/internal/server"
	"github.com/yourname/pulsechaos/internal/sysutil"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "pulsechaos:", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cfg, showVersion, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if showVersion {
		fmt.Fprintln(stdout, "pulsechaos", version)
		return nil
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	outputDir, err := filepath.Abs(cfg.Report.OutputDir)
	if err != nil {
		return err
	}

	warning, err := sysutil.CheckUlimit(cfg.Load.MaxVUs())
	if err != nil {
		fmt.Fprintln(stderr, "WARNING: could not check the open-file limit:", err)
	}
	if warning != "" {
		fmt.Fprintln(stderr, "WARNING:", warning)
	}

	collector := metrics.NewShardedCollector()
	engineCfg := cfg.EngineConfig()
	engineCfg.Collector = collector
	if cfg.DataPool.CSVFile != "" || cfg.Target.HasPlaceholders() {
		renderer, err := config.NewTemplateRenderer(cfg.Target, cfg.DataPool)
		if err != nil {
			return err
		}
		engineCfg.RequestBuilder = renderer.Render
	}
	runner, err := engine.NewRunner(engineCfg)
	if err != nil {
		return err
	}

	var telemetry *server.TelemetryServer
	var serverDone <-chan error
	if cfg.Telemetry.Enabled {
		telemetry, err = server.NewTelemetryServer(cfg.Telemetry.Addr)
		if err != nil {
			return err
		}
		listener, err := net.Listen("tcp", cfg.Telemetry.Addr)
		if err != nil {
			return fmt.Errorf("start dashboard: %w", err)
		}
		done := make(chan error, 1)
		serverDone = done
		go func() { done <- telemetry.Serve(context.Background(), listener) }()
		address := listener.Addr().(*net.TCPAddr)
		host := address.IP
		if host.IsUnspecified() {
			host = net.IPv4(127, 0, 0, 1)
			if address.IP.To4() == nil {
				host = net.IPv6loopback
			}
		}
		url := "http://" + net.JoinHostPort(host.String(), fmt.Sprint(address.Port))
		fmt.Fprintln(stdout, "Dashboard:", url)
	}

	history := make([]metrics.WindowSnapshot, 0, 128)
	publish := func(snap metrics.WindowSnapshot) {
		if telemetry != nil {
			telemetry.Broker.Publish(snap)
		}
		history = append(history, snap)
		label := "Live"
		if snap.Finished {
			label = "Finished"
		}
		fmt.Fprintf(stdout, "%s %6.1fs | %d VUs | %.1f QPS | %.2f%% success | %d requests\n",
			label, snap.ElapsedSec, snap.ActiveVUs, snap.WindowQPS, snap.SuccessRate*100, snap.TotalRequests)
	}
	stopPolling := make(chan struct{})
	pollDone := make(chan struct{})
	ticker := time.NewTicker(500 * time.Millisecond)
	go func() {
		defer close(pollDone)
		defer ticker.Stop()
		for {
			select {
			case <-stopPolling:
				return
			case <-ticker.C:
				publish(collector.Snapshot(runner.ActiveVUs(), false))
			}
		}
	}()

	_, runErr := runner.Run(ctx)
	close(stopPolling)
	<-pollDone
	// Take the terminal snapshot after the ticker exits so its event ID follows
	// every live frame, even when a ticker fires as the workers drain.
	final := collector.Snapshot(runner.ActiveVUs(), true)
	publish(final)
	if errors.Is(runErr, context.Canceled) && ctx.Err() != nil {
		fmt.Fprintln(stdout, "Interrupted. Load runner stopped.")
		runErr = nil
	}

	files, reportErr := report.Generate(outputDir, report.Input{
		Target: cfg.Target.URL, Final: final, History: history, ChaosEnabled: cfg.Chaos.Enabled,
	})
	if files.HTML != "" {
		fmt.Fprintln(stdout, "HTML report:", files.HTML)
	}
	if files.Markdown != "" {
		fmt.Fprintln(stdout, "Markdown report:", files.Markdown)
	}

	var serverErr error
	if telemetry != nil {
		shutdownErr := telemetry.Shutdown(context.Background())
		serverErr = errors.Join(shutdownErr, <-serverDone)
	}
	return errors.Join(runErr, reportErr, serverErr)
}
