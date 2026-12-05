# PulseChaos benchmark report

| Run | Value |
| --- | --- |
| Target | {{cell .Target}} |
| Generated | {{.Generated}} |
{{range .Summary}}| {{.Label}} | {{.Value}} |
{{end}}
## Latency percentiles

| Percentile | Latency |
| --- | --- |
{{range .Percentiles}}| {{.Label}} | {{.Value}} |
{{end}}
## HTTP status codes
{{if .StatusCodes}}
| Status | Requests |
| --- | ---: |
{{range $code, $count := .StatusCodes}}| {{$code}} | {{$count}} |
{{end}}{{else}}
No status codes recorded.
{{end}}
## Error distribution
{{if .ErrorCounts}}
| Category | Requests |
| --- | ---: |
{{range $category, $count := .ErrorCounts}}| {{$category}} | {{$count}} |
{{end}}{{else}}
No classified errors recorded.
{{end}}
## Diagnosis
{{range .Diagnosis}}
### {{.Severity}} · {{.Title}}

{{.Detail}}
{{with .Recommendation}}
{{.}}
{{end}}{{end}}
