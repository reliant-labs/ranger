-- Leased consistency, review fix 13 (docs/design/leased-consistency.md):
-- a deleted LEASED job leaves a tombstone so that a job recreated under the
-- same (namespace, name) stays quarantined until every lease granted under
-- the old job has run out, whatever the new job's lease_duration.

CREATE TABLE job_tombstones (
    namespace  TEXT        NOT NULL,
    name       TEXT        NOT NULL,
    -- When every lease of the deleted job has certainly ended, by the
    -- database clock: the deletion's lock time + (lease_duration + 500ms)
    -- stretched by the 1% clock-rate bound.
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (namespace, name)
);

COMMENT ON TABLE job_tombstones IS 'forge:no-entity';

-- ranger_job_is_leased reports whether a stored JobSpec (protojson, either
-- field spelling) is CONSISTENCY_MODE_LEASED.
CREATE FUNCTION ranger_job_is_leased(spec JSONB) RETURNS BOOLEAN
    LANGUAGE sql IMMUTABLE AS $$
    SELECT COALESCE(spec->>'consistency', '') IN ('CONSISTENCY_MODE_LEASED', '2')
$$;

-- ranger_job_lease_gap is a LEASED spec's lease_duration + 500ms. CreateJob
-- always stores lease_duration; a spec without a parseable one gets the
-- largest gap any job can have (task_ttl is at most 1h), never a short one.
CREATE FUNCTION ranger_job_lease_gap(spec JSONB) RETURNS INTERVAL
    LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN COALESCE(spec->>'lease_duration', spec->>'leaseDuration') ~ '^[0-9]+(\.[0-9]+)?s$'
            THEN make_interval(secs => rtrim(COALESCE(spec->>'lease_duration', spec->>'leaseDuration'), 's')::float8 + 0.5)
        ELSE interval '3600.5 seconds'
    END
$$;

-- Before a LEASED job's row is deleted: lock every task row of the job, so
-- every grant of the job was issued (committed) before this point and none
-- can be issued after (a waiting heartbeat finds its row gone), then record
-- the tombstone from clock_timestamp() — the lock time, not the
-- transaction's start. Expired tombstones are pruned an hour later.
CREATE FUNCTION ranger_job_tombstone() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF ranger_job_is_leased(OLD.spec) THEN
        PERFORM 1 FROM tasks WHERE job_id = OLD.id ORDER BY task_id FOR UPDATE;
        INSERT INTO job_tombstones (namespace, name, expires_at)
        VALUES (COALESCE(NULLIF(OLD.namespace, ''), 'default'), OLD.name,
                clock_timestamp() + ranger_job_lease_gap(OLD.spec) * 1.01)
        ON CONFLICT (namespace, name) DO UPDATE
            SET expires_at = GREATEST(job_tombstones.expires_at, EXCLUDED.expires_at);
    END IF;
    DELETE FROM job_tombstones WHERE expires_at < now() - interval '1 hour';
    RETURN OLD;
END
$$;

CREATE TRIGGER ranger_job_tombstone BEFORE DELETE ON jobs
    FOR EACH ROW EXECUTE FUNCTION ranger_job_tombstone();
