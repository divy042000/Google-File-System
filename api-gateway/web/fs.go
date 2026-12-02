package web

import "embed"

// FS holds static admin assets served by the gateway.
//
//go:embed admin.html
var FS embed.FS
