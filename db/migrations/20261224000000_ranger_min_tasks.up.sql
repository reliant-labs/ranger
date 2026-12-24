-- forge:backward-compatible — two columns an older release neither reads nor
-- writes (one defaulted, one nullable), so it can be rolled back to.
-- A leader holding a job's first assignment for spec.min_tasks reports how far
-- it is with each lease renewal, for GetJobStatus. Meaningful only while
-- last_step_outcome is 'awaiting_min_tasks'.
ALTER TABLE job_leases
    ADD COLUMN awaiting_tasks_have INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN awaiting_publish_by TIMESTAMPTZ;
