-- +goose Up
ALTER TABLE runs
    ADD COLUMN dispatch_token TEXT NOT NULL DEFAULT '',
    ADD COLUMN dispatch_started_at TIMESTAMPTZ;

CREATE UNIQUE INDEX tasklog_run_task_logs_position
    ON task_logs (run_task_logs, position);
DROP INDEX tasklog_position_run_task_logs;

-- +goose Down
CREATE UNIQUE INDEX tasklog_position_run_task_logs
    ON task_logs (position, run_task_logs);
DROP INDEX tasklog_run_task_logs_position;

ALTER TABLE runs
    DROP COLUMN dispatch_started_at,
    DROP COLUMN dispatch_token;
