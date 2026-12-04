package postgres

import (
	"bytes"
	"strings"
	"testing"

	"entgo.io/ent/dialect/sql/schema"
)

func TestPostgresEntSchemaMatchesMigrations(t *testing.T) {
	db := postgresTestDB(t)
	// WriteTo inspects the migrated database and sends any proposed changes to
	// the buffer. Drop options make leftover columns and indexes visible.
	var diff bytes.Buffer
	if err := db.client.Schema.WriteTo(t.Context(), &diff, schema.WithDropColumn(true), schema.WithDropIndex(true)); err != nil {
		t.Fatalf("compare Goose migrations to the ent schema: %v", err)
	}
	if changes := strings.TrimSpace(diff.String()); changes != "" {
		t.Fatalf("Goose migrations and the ent schema differ. Update the schema or add a versioned migration:\n%s", changes)
	}
}
