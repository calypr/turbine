package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/schema/edge"
	"entgo.io/ent/schema/field"
)

// RunLog is the WES run-level log (wes.Log): the command, timing, stdout/stderr
// URLs and exit code captured once a run reaches a terminal state.
//
// Every field is nullable because the WES schema marks all of them optional, and
// because the row itself does not exist until the watcher writes it.
type RunLog struct {
	ent.Schema
}

// Fields of the RunLog.
func (RunLog) Fields() []ent.Field {
	return []ent.Field{
		field.Int("id").SchemaType(map[string]string{dialect.Postgres: "serial"}),
		field.String("name").SchemaType(postgresText).Optional().Nillable(),
		// Pointer-typed JSON so the generated Go type is *[]string, matching
		// wes.Log exactly and preserving the nil-vs-empty distinction. A TEXT[]
		// column could not represent "absent" separately from "empty".
		field.JSON("cmd", (*[]string)(nil)).Optional(),
		field.String("start_time").SchemaType(postgresText).Optional().Nillable(),
		field.String("end_time").SchemaType(postgresText).Optional().Nillable(),
		field.String("stdout").SchemaType(postgresText).Optional().Nillable(),
		field.String("stderr").SchemaType(postgresText).Optional().Nillable(),
		field.Int32("exit_code").Optional().Nillable(),
		field.JSON("system_logs", (*[]string)(nil)).Optional(),
	}
}

// Edges of the RunLog.
func (RunLog) Edges() []ent.Edge {
	return []ent.Edge{
		edge.From("run", Run.Type).Ref("run_log").Unique().Required(),
	}
}
