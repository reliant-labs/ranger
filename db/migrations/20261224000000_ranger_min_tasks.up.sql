-- forge:backward-compatible — two columns an older release neither reads nor
-- writes (one defaulted, one nullable), and a trigger that keeps the specs it
-- reads free of the new fields unless a job sets them (below).
-- A leader holding a job's first assignment for spec.min_tasks reports how far
-- it is with each lease renewal, for GetJobStatus. Meaningful only while
-- last_step_outcome is 'awaiting_min_tasks'.
ALTER TABLE job_leases
    ADD COLUMN awaiting_tasks_have INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN awaiting_publish_by TIMESTAMPTZ;

-- An older release parses jobs.spec strictly, and the server stores every field
-- of a spec, set or not: without this, any job written by this release would
-- fail that release's ListJobs after a rollback. An unset min_tasks or
-- min_tasks_timeout is therefore not stored. A job that does set them must have
-- them removed before an older release can list jobs.
CREATE FUNCTION jobs_omit_unset_min_tasks() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.spec -> 'min_tasks' = '0'::jsonb THEN
        NEW.spec := NEW.spec - 'min_tasks';
    END IF;
    IF NEW.spec -> 'min_tasks_timeout' = 'null'::jsonb THEN
        NEW.spec := NEW.spec - 'min_tasks_timeout';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER jobs_omit_unset_min_tasks
    BEFORE INSERT OR UPDATE OF spec ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_omit_unset_min_tasks();
