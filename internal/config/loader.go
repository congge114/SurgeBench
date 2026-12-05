package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// Load overlays one UTF-8 configuration file on the defaults. Relative paths
// explicitly provided in the file are resolved against its directory.
func Load(path string) (BenchmarkConfig, error) {
	path = filepath.Clean(path)
	data, err := os.ReadFile(path)
	if err != nil {
		return BenchmarkConfig{}, err
	}
	if !utf8.Valid(data) {
		return BenchmarkConfig{}, fmt.Errorf("%s: configuration must be UTF-8", path)
	}
	data = bytes.TrimPrefix(data, []byte("\ufeff"))

	cfg := Defaults()
	// Keep the built-in output directory relative to the caller's working directory.
	cfg.Report.OutputDir = ""
	var decode func(any) error
	switch strings.ToLower(filepath.Ext(path)) {
	case ".yaml", ".yml":
		decoder := yaml.NewDecoder(bytes.NewReader(data))
		decoder.KnownFields(true)
		decode = decoder.Decode
	case ".json":
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		decode = decoder.Decode
	default:
		return BenchmarkConfig{}, fmt.Errorf("%s: expected .yaml, .yml, or .json", path)
	}
	if err := decode(&cfg); err != nil {
		return BenchmarkConfig{}, fmt.Errorf("%s: %w", path, err)
	}
	var extra any
	if err := decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return BenchmarkConfig{}, fmt.Errorf("%s: %w", path, err)
		}
		return BenchmarkConfig{}, fmt.Errorf("%s: expected one configuration document", path)
	}

	dir := filepath.Dir(path)
	if cfg.DataPool.CSVFile != "" {
		cfg.DataPool.CSVFile = resolvePath(dir, cfg.DataPool.CSVFile)
	}
	if cfg.Report.OutputDir == "" {
		cfg.Report.OutputDir = Defaults().Report.OutputDir
	} else {
		cfg.Report.OutputDir = resolvePath(dir, cfg.Report.OutputDir)
	}
	return cfg, nil
}

func resolvePath(dir, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(dir, path)
}
