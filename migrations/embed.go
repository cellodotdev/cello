// Package migrations embeds the goose SQL migrations into the binary.
package migrations

import "embed"

// FS contains every *.sql migration file in this directory.
//
//go:embed *.sql
var FS embed.FS
