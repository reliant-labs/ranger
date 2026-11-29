-- Leased consistency, review fix 18 (docs/design/leased-consistency.md):
-- deleting a LEASED job's task row tells the assigner no process under that
-- task id holds a lease. A v0.1 control-plane replica (mixed-version
-- upgrade) would delete such rows on Deregister without the checks v0.2
-- makes, so deletes of a LEASED job's task rows are refused unless the
-- transaction declares itself lease-aware (v0.2's store sets
-- ranger.lease_aware = on) or the job itself is being deleted (cascade: the
-- job row is already gone).
CREATE FUNCTION ranger_leased_task_delete_guard() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('ranger.lease_aware', true) = 'on' THEN
        RETURN OLD;
    END IF;
    IF EXISTS (SELECT 1 FROM jobs WHERE id = OLD.job_id AND ranger_job_is_leased(spec)) THEN
        RAISE EXCEPTION 'ranger: task rows of LEASED job % can only be deleted by a lease-aware (v0.2+) control plane', OLD.job_id
            USING ERRCODE = 'RL001';
    END IF;
    RETURN OLD;
END
$$;

CREATE TRIGGER ranger_leased_task_delete_guard BEFORE DELETE ON tasks
    FOR EACH ROW EXECUTE FUNCTION ranger_leased_task_delete_guard();
