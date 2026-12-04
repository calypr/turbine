package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/schema/edge"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

// TaskLog is one entry of the WES `task_logs` array (wes.TaskLog) — one per
// nested task/workflow step of a run.
//
// `position` is the entry's index in the array. RunRecord.TaskLogs is an ordered
// sequence, so reads must be `ORDER BY position`; without it Postgres could
// return the steps out of order. SetLog rewrites a run's rows in one transaction.
type TaskLog struct {
	ent.Schema
}

// Fields of the TaskLog.
func (TaskLog) Fields() []ent.Field {
	return []ent.Field{
		field.Int("id").SchemaType(map[string]string{dialect.Postgres: "serial"}),
		field.Int("position").SchemaType(map[string]string{dialect.Postgres: "integer"}),
		field.String("run_task_logs").SchemaType(postgresText).Immutable(),
		field.String("task_id").SchemaType(postgresText),
		field.String("name").SchemaType(postgresText),
		// Pointer-typed JSON so the generated Go type is *[]string, matching
		// wes.TaskLog exactly (see the note in runlog.go).
		field.JSON("cmd", (*[]string)(nil)).Optional(),
		field.String("start_time").SchemaType(postgresText).Optional().Nillable(),
		field.String("end_time").SchemaType(postgresText).Optional().Nillable(),
		field.String("stdout").SchemaType(postgresText).Optional().Nillable(),
		field.String("stderr").SchemaType(postgresText).Optional().Nillable(),
		field.Int32("exit_code").Optional().Nillable(),
		field.JSON("system_logs", (*[]string)(nil)).Optional(),
		field.String("tes_uri").SchemaType(postgresText).Optional().Nillable(),
	}
}

// Edges of the TaskLog.
func (TaskLog) Edges() []ent.Edge {
	return []ent.Edge{
		edge.From("run", Run.Type).Ref("task_logs").Field("run_task_logs").Unique().Required().Immutable(),
	}
}

// Indexes of the TaskLog.
func (TaskLog) Indexes() []ent.Index {
	// Every read of a run's task logs is "all rows for run_id, ordered by
	// position"; the unique index serves that lookup and stops two rows from
	// claiming the same array slot. The run edge contributes the run_id column.
	return []ent.Index{
		index.Fields("run_task_logs", "position").Unique(),
	}
}
