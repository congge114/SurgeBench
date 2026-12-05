package config

import (
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/google/uuid"
)

var placeholderPattern = regexp.MustCompile(`\{\{([^{}]*)\}\}`)

type variable uint8

const (
	literal variable = iota
	requestUUID
	requestSequence
	csvColumn
)

type part struct {
	value  string
	kind   variable
	column int
}

type compiledTemplate []part

type substitutions struct {
	uuid, seq string
	row       []string
}

// TemplateRenderer is immutable after construction except for its atomic
// request counter. Every placement in a request shares the same UUID and row.
type TemplateRenderer struct {
	url, body compiledTemplate
	headers   map[string]compiledTemplate
	rows      [][]string
	needsUUID bool
	sequence  atomic.Uint64
}

func (t TargetConfig) HasPlaceholders() bool {
	if strings.Contains(t.URL, "{{") || strings.Contains(t.Body, "{{") {
		return true
	}
	for _, value := range t.Headers {
		if strings.Contains(value, "{{") {
			return true
		}
	}
	return false
}

func NewTemplateRenderer(target TargetConfig, pool DataPoolConfig) (*TemplateRenderer, error) {
	renderer := &TemplateRenderer{headers: make(map[string]compiledTemplate, len(target.Headers))}
	var columns map[string]int
	var err error
	if pool.CSVFile != "" {
		columns, renderer.rows, err = loadCSV(pool.CSVFile)
		if err != nil {
			return nil, err
		}
	}
	compile := func(label, value string) (compiledTemplate, error) {
		template, err := compileTemplate(value, columns)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", label, err)
		}
		for _, piece := range template {
			renderer.needsUUID = renderer.needsUUID || piece.kind == requestUUID
		}
		return template, nil
	}
	if renderer.url, err = compile("target.url", target.URL); err != nil {
		return nil, err
	}
	if renderer.body, err = compile("target.body", target.Body); err != nil {
		return nil, err
	}
	for key, value := range target.Headers {
		if !validHeaderName(key) {
			return nil, fmt.Errorf("invalid target header %q", key)
		}
		template, err := compile("header "+key, value)
		if err != nil {
			return nil, err
		}
		renderer.headers[key] = template
	}

	sample := substitutions{uuid: "123e4567-e89b-42d3-a456-426614174000", seq: "1"}
	for i := 0; i < max(1, len(renderer.rows)); i++ {
		if len(renderer.rows) > 0 {
			sample.row = renderer.rows[i]
		}
		if err := renderer.validateSample(sample); err != nil {
			if len(renderer.rows) > 0 {
				return nil, fmt.Errorf("CSV row %d: %w", i+1, err)
			}
			return nil, err
		}
	}
	return renderer, nil
}

func (r *TemplateRenderer) validateSample(values substitutions) error {
	parsed, err := url.ParseRequestURI(r.url.render(values))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return errors.New("rendered target URL must be an absolute HTTP or HTTPS URL")
	}
	for key, template := range r.headers {
		if !validHeaderValue(template.render(values)) {
			return fmt.Errorf("rendered header %q contains an invalid byte", key)
		}
	}
	return nil
}

func compileTemplate(value string, columns map[string]int) (compiledTemplate, error) {
	var fragments compiledTemplate
	offset := 0
	for _, match := range placeholderPattern.FindAllStringSubmatchIndex(value, -1) {
		prefix := value[offset:match[0]]
		if strings.Contains(prefix, "{{") {
			return nil, errors.New("unclosed template placeholder")
		}
		fragments = append(fragments, part{value: prefix})
		name := strings.TrimSpace(value[match[2]:match[3]])
		switch {
		case name == "uuid":
			fragments = append(fragments, part{kind: requestUUID})
		case name == "seq":
			fragments = append(fragments, part{kind: requestSequence})
		case strings.HasPrefix(name, "csv."):
			column, ok := columns[strings.TrimPrefix(name, "csv.")]
			if !ok {
				return nil, fmt.Errorf("unknown CSV column in {{%s}}", name)
			}
			fragments = append(fragments, part{kind: csvColumn, column: column})
		default:
			return nil, fmt.Errorf("unknown placeholder {{%s}}", name)
		}
		offset = match[1]
	}
	suffix := value[offset:]
	if strings.Contains(suffix, "{{") {
		return nil, errors.New("unclosed template placeholder")
	}
	return append(fragments, part{value: suffix}), nil
}

func (t compiledTemplate) render(values substitutions) string {
	if len(t) == 1 {
		return t[0].value
	}
	var result strings.Builder
	for _, piece := range t {
		switch piece.kind {
		case literal:
			result.WriteString(piece.value)
		case requestUUID:
			result.WriteString(values.uuid)
		case requestSequence:
			result.WriteString(values.seq)
		case csvColumn:
			result.WriteString(values.row[piece.column])
		}
	}
	return result.String()
}

// Render performs literal substitution. Supply already escaped CSV fields
// when substituting within a URL component or a structured body such as JSON.
func (r *TemplateRenderer) Render() (string, http.Header, []byte, error) {
	var values substitutions
	if r.needsUUID {
		id, err := uuid.NewRandom()
		if err != nil {
			return "", nil, nil, fmt.Errorf("generate request UUID: %w", err)
		}
		values.uuid = id.String()
	}
	n := r.sequence.Add(1)
	values.seq = strconv.FormatUint(n, 10)
	if len(r.rows) > 0 {
		values.row = r.rows[(n-1)%uint64(len(r.rows))]
	}
	headers := make(http.Header, len(r.headers))
	for key, template := range r.headers {
		headers.Set(key, template.render(values))
	}
	return r.url.render(values), headers, []byte(r.body.render(values)), nil
}

func loadCSV(path string) (map[string]int, [][]string, error) {
	path = filepath.Clean(path)
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()

	buffered := bufio.NewReader(file)
	if prefix, _ := buffered.Peek(3); string(prefix) == "\ufeff" {
		_, _ = buffered.Discard(3)
	}
	reader := csv.NewReader(buffered)
	names, err := reader.Read()
	if err != nil {
		return nil, nil, fmt.Errorf("read CSV header from %s: %w", path, err)
	}
	columns := make(map[string]int, len(names))
	for i, name := range names {
		name = strings.TrimSpace(name)
		if _, exists := columns[name]; exists || name == "" || !utf8.ValidString(name) {
			return nil, nil, fmt.Errorf("%s: invalid or duplicate CSV column %q", path, name)
		}
		columns[name] = i
	}
	var rows [][]string
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, nil, fmt.Errorf("read CSV data from %s: %w", path, err)
		}
		for _, value := range row {
			if !utf8.ValidString(value) {
				return nil, nil, fmt.Errorf("%s: CSV values must be UTF-8", path)
			}
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil, nil, fmt.Errorf("%s: no CSV data rows", path)
	}
	return columns, rows, nil
}
