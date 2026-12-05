package web

import "embed"

// DistFS contains the dashboard HTML, styles, and script.
//
//go:embed all:dist
var DistFS embed.FS
