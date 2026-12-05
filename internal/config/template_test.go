package config

import (
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestConcurrentTemplateRendering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.csv")
	if err := os.WriteFile(path, []byte("\ufeff\"name\"\nalice\nbob\ncarol\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	renderer, err := NewTemplateRenderer(TargetConfig{
		URL: "http://localhost/items/{{seq}}?name={{csv.name}}",
		Headers: map[string]string{
			"X-UUID": "{{uuid}}", "X-Sequence": "{{seq}}", "X-Name": "{{csv.name}}",
		},
		Body: "{{uuid}}|{{seq}}|{{csv.name}}|{{uuid}}",
	}, DataPoolConfig{CSVFile: path})
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		seq  int
		uuid uuid.UUID
	}
	const requests = 96
	rows := []string{"alice", "bob", "carol"}
	results := make(chan result, requests)
	start := make(chan struct{})
	var workers sync.WaitGroup
	for range requests {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			rawURL, headers, body, err := renderer.Render()
			if err != nil {
				t.Error(err)
				return
			}
			seq, err := strconv.Atoi(headers.Get("X-Sequence"))
			if err != nil || seq < 1 || seq > requests {
				t.Errorf("invalid sequence header %q", headers.Get("X-Sequence"))
				return
			}
			rawID := headers.Get("X-UUID")
			id, err := uuid.Parse(rawID)
			if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 {
				t.Errorf("expected RFC 4122 UUID v4, got %q", rawID)
				return
			}
			name := rows[(seq-1)%len(rows)]
			parsed, err := url.Parse(rawURL)
			if err != nil || parsed.Path != "/items/"+strconv.Itoa(seq) ||
				parsed.Query().Get("name") != name || headers.Get("X-Name") != name ||
				string(body) != strings.Join([]string{rawID, strconv.Itoa(seq), name, rawID}, "|") {
				t.Errorf("inconsistent substitutions for seq %d: %q %v %q", seq, rawURL, headers, body)
			}
			results <- result{seq, id}
		}()
	}
	close(start)
	workers.Wait()
	close(results)
	sequences := make(map[int]bool, requests)
	ids := make(map[uuid.UUID]bool, requests)
	for got := range results {
		if ids[got.uuid] || sequences[got.seq] {
			t.Errorf("duplicate sequence or UUID: %+v", got)
		}
		sequences[got.seq] = true
		ids[got.uuid] = true
	}
	if len(ids) != requests || len(sequences) != requests {
		t.Fatalf("received %d UUIDs and %d sequences, want %d", len(ids), len(sequences), requests)
	}
}

func TestTemplateValidation(t *testing.T) {
	for _, body := range []string{"{{unknown}}", "{{csv.missing}}", "{{seq"} {
		_, err := NewTemplateRenderer(TargetConfig{URL: "http://localhost", Body: body}, DataPoolConfig{})
		if err == nil {
			t.Errorf("invalid template %q was accepted", body)
		}
	}
	path := filepath.Join(t.TempDir(), "bad.csv")
	if err := os.WriteFile(path, []byte("name\n\"alice\nbob\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := NewTemplateRenderer(TargetConfig{
		URL: "http://localhost", Headers: map[string]string{"X-Name": "{{csv.name}}"},
	}, DataPoolConfig{CSVFile: path})
	if err == nil {
		t.Fatal("rendered newline was allowed in a header")
	}
}

func TestLoadYAMLAndJSON(t *testing.T) {
	tests := []struct{ filename, content string }{
		{"benchmark.yaml", "target: {url: 'http://localhost'}\nload: {vus: 2, duration: 1250ms}\ndata_pool: {csv_file: users.csv}\nreport: {output_dir: reports}\n"},
		{"benchmark.json", `{"target":{"url":"http://localhost"},"load":{"vus":2,"duration":"1250ms"},"data_pool":{"csv_file":"users.csv"},"report":{"output_dir":"reports"}}`},
	}
	for _, test := range tests {
		t.Run(test.filename, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, test.filename)
			if err := os.WriteFile(path, []byte(test.content), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			if cfg.EngineConfig().Duration != 1250*time.Millisecond || cfg.Load.VUs != 2 ||
				cfg.DataPool.CSVFile != filepath.Join(dir, "users.csv") ||
				cfg.Report.OutputDir != filepath.Join(dir, "reports") {
				t.Fatalf("unexpected config: %+v", cfg)
			}
		})
	}
}
