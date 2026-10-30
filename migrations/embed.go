// Package migrations embeds the SQL schema so the server can self-migrate on start.
package migrations

import _ "embed"

//go:embed 001_init.sql
var InitSQL string
