// Package migrations embeds the SQL migrations of the onboarding-service database.
package migrations

import "embed"

// FS holds the goose migrations, applied in file name order when the service starts.
//
//go:embed *.sql
var FS embed.FS
