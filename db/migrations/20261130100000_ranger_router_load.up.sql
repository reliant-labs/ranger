-- Router load reports (docs/design/envoy.md, "Decision 6"): a proxy or SDK
-- router that routes a job's requests reports the load it sent to each key
-- range, and the "router" load source sums those reports across routers.

-- A new role: "proxy" may read assignments and job status like a routing key
-- (persisted as 'clerk') and report load, and may not register, heartbeat or
-- evict a task.
ALTER TABLE api_keys DROP CONSTRAINT api_keys_role_check;
ALTER TABLE api_keys ADD CONSTRAINT api_keys_role_check CHECK (role IN ('admin', 'dataplane', 'clerk', 'proxy'));

-- router_load_reports: one row per reported window, like task_load_reports,
-- but keyed by the reporting router process (reporter_id, incarnation) rather
-- than a task: a router is not a task, so there is no tasks row to reference.
-- Rows go with their job. payload is a serialized shared.v1.LoadReport.
CREATE TABLE router_load_reports (
    job_id       TEXT        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    reporter_id  TEXT        NOT NULL,
    incarnation  TEXT        NOT NULL,
    generation   BIGINT      NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    payload      BYTEA       NOT NULL,
    reported_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, reporter_id, incarnation, window_end)
);

-- Listing a job's recent reports, and pruning what has aged out.
CREATE INDEX router_load_reports_job_reported_idx ON router_load_reports (job_id, reported_at);

COMMENT ON TABLE router_load_reports IS 'forge:no-entity';
COMMENT ON COLUMN router_load_reports.payload IS 'forge:readable serialized shared.v1.LoadReport (per-slice load numbers), not a credential';
