-- +goose Up
-- Turbine Postgres backend, initial schema.
--
-- This is the baseline: migration tracking starts here and there is deliberately
-- no migration off the pre-ORM JSONB `runs`/`id_counter` tables, which only ever
-- existed on a development branch.
--
-- Shape of the schema (see dbi/ent/schema/*.go, which is the source of truth and
-- generates dbi/ent/migrate/schema.go):
--
--   runs      one row per WES run: the watcher-tracked state plus the submitted
--             wes.RunRequest, normalized into columns wherever the WES schema
--             defines a scalar. workflow_params/tags/workflow_engine_parameters
--             stay JSONB because the WES schema defines them as arbitrary maps.
--   run_logs  the run-level wes.Log, 1:1 and absent until the run reaches a
--             terminal state, so the row the watcher updates every tick stays
--             narrow.
--   task_logs one row per nested task (the WES task_logs array). `position`
--             preserves the array order; reads must ORDER BY it.
--
-- cmd/system_logs are JSONB rather than TEXT[] because the WES schema marks them
-- optional and Turbine round-trips "absent" separately from "empty", which a
-- TEXT[] column cannot express.
--
-- run_id_seq replaces the old id_counter table. Note that sequence values are not
-- rolled back with their transaction, so a failed insert can leave a gap in the
-- run-N numbering. WES run ids are opaque strings and the in-memory backend never
-- reuses an id either, so gaps are legal.

-- +goose StatementBegin
CREATE SEQUENCE run_id_seq;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE runs (
    id                       TEXT PRIMARY KEY,
    engine_name              TEXT NOT NULL,
    state                    TEXT NOT NULL,
    backend_id               TEXT NOT NULL DEFAULT '',
    output_dir               TEXT NOT NULL DEFAULT '',
    workflow_url             TEXT NOT NULL,
    workflow_type            TEXT NOT NULL,
    workflow_type_version    TEXT NOT NULL,
    workflow_engine          TEXT,
    workflow_engine_version  TEXT,
    workflow_params          JSONB,
    tags                     JSONB,
    workflow_engine_params   JSONB
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE INDEX run_state ON runs (state);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE run_logs (
    id           SERIAL NOT NULL PRIMARY KEY,
    name         TEXT,
    cmd          JSONB,
    start_time   TEXT,
    end_time     TEXT,
    stdout       TEXT,
    stderr       TEXT,
    exit_code    INTEGER,
    system_logs  JSONB,
    run_run_log  TEXT NOT NULL UNIQUE,
    CONSTRAINT run_logs_runs_run_log FOREIGN KEY (run_run_log)
        REFERENCES runs (id) ON DELETE CASCADE
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TABLE task_logs (
    id             SERIAL NOT NULL PRIMARY KEY,
    position       INTEGER NOT NULL,
    task_id        TEXT NOT NULL,
    name           TEXT NOT NULL,
    cmd            JSONB,
    start_time     TEXT,
    end_time       TEXT,
    stdout         TEXT,
    stderr         TEXT,
    exit_code      INTEGER,
    system_logs    JSONB,
    tes_uri        TEXT,
    run_task_logs  TEXT NOT NULL,
    CONSTRAINT task_logs_runs_task_logs FOREIGN KEY (run_task_logs)
        REFERENCES runs (id) ON DELETE CASCADE
);
-- +goose StatementEnd

-- +goose StatementBegin
CREATE UNIQUE INDEX tasklog_position_run_task_logs
    ON task_logs (position, run_task_logs);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS task_logs;
-- +goose StatementEnd

-- +goose StatementBegin
DROP TABLE IF EXISTS run_logs;
-- +goose StatementEnd

-- +goose StatementBegin
DROP TABLE IF EXISTS runs;
-- +goose StatementEnd

-- +goose StatementBegin
DROP SEQUENCE IF EXISTS run_id_seq;
-- +goose StatementEnd
