// Package schema defines the ent model for Turbine's Postgres backend.
package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema/edge"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

var postgresText = map[string]string{dialect.Postgres: "text"}

// Run is the server-side record for a single WES run: the submitted RunRequest
// plus the state the watcher tracks while the run advances.
//
// The request is normalized into columns wherever the WES schema defines a
// scalar, and kept as JSONB only where the schema defines an arbitrary map
// (workflow_params, tags, workflow_engine_parameters) — normalizing those would
// lose type fidelity without buying a query.
//
// Optional fields are declared `.Optional().Nillable()` so the generated Go type
// matches the generated WES type exactly (*string, *int32, *[]string,
// *map[string]string), which keeps the RunRecord <-> Run mapping lossless for the
// nil-vs-empty distinction the WES API round-trips.
type Run struct {
	ent.Schema
}

// Fields of the Run.
func (Run) Fields() []ent.Field {
	return []ent.Field{
		// The WES run id ("run-N"), allocated from the run_id_seq sequence so
		// concurrent Turbine processes share one monotonic counter and the ids
		// stay interchangeable with the in-memory backend.
		field.String("id").SchemaType(postgresText).Immutable(),
		field.String("engine_name").SchemaType(postgresText),
		// WES state as a plain string (see storage.IsTerminalState). Deliberately not
		// a Postgres enum: adding a state would otherwise require a schema
		// migration on every WES spec change.
		field.String("state").SchemaType(postgresText),
		field.String("backend_id").SchemaType(postgresText).Default(""),
		field.String("output_dir").SchemaType(postgresText).Default(""),
		field.String("dispatch_token").SchemaType(postgresText).Default(""),
		field.Time("dispatch_started_at").Optional().Nillable(),

		// wes.RunRequest — required scalars.
		field.String("workflow_url").SchemaType(postgresText),
		field.String("workflow_type").SchemaType(postgresText),
		field.String("workflow_type_version").SchemaType(postgresText),

		// wes.RunRequest — optional scalars.
		field.String("workflow_engine").SchemaType(postgresText).Optional().Nillable(),
		field.String("workflow_engine_version").SchemaType(postgresText).Optional().Nillable(),

		// wes.RunRequest — arbitrary maps, opaque by spec. Pointer types so the
		// generated Go type is *map[...] and matches wes.RunRequest exactly
		// (field.JSON has no .Nillable(); the pointer type is the nillable form).
		field.JSON("workflow_params", (*map[string]any)(nil)).Optional(),
		field.JSON("tags", (*map[string]string)(nil)).Optional(),
		field.JSON("workflow_engine_params", (*map[string]string)(nil)).Optional(),
	}
}

// Edges of the Run.
func (Run) Edges() []ent.Edge {
	return []ent.Edge{
		// The run's top-level log, absent until the watcher reaches a terminal
		// state. Kept off the runs table so the row the watcher updates every tick
		// stays narrow. Cascade delete so removing a run takes its log with it.
		edge.To("run_log", RunLog.Type).Unique().
			Annotations(entsql.OnDelete(entsql.Cascade)),
		// One entry per nested task, ordered by TaskLog.position.
		edge.To("task_logs", TaskLog.Type).
			Annotations(entsql.OnDelete(entsql.Cascade)),
	}
}

// Indexes of the Run.
func (Run) Indexes() []ent.Index {
	// ListActiveRuns filters on state.
	return []ent.Index{
		index.Fields("state"),
	}
}
