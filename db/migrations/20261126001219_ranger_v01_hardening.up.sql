-- v0.1 hardening, from the code review (docs/review/v0.1-review.md).

-- M1: incarnations are ordered by when the process started, so a heartbeat
-- from an older incarnation of a task_id is refused as superseded instead
-- of flipping the row back and forth. NULL for rows written before this
-- column existed (treated as oldest).
ALTER TABLE tasks ADD COLUMN started_at TIMESTAMPTZ;

-- M2: split the data-plane role. "clerk" keys may only read assignments
-- (GetAssignment, WatchAssignment); "dataplane" keys are for tasks
-- (Heartbeat, Deregister) and may also read.
ALTER TABLE api_keys DROP CONSTRAINT api_keys_role_check;
ALTER TABLE api_keys ADD CONSTRAINT api_keys_role_check CHECK (role IN ('admin', 'dataplane', 'clerk'));

-- Low 13: deleting a job no longer silently revokes its scoped keys; the
-- scope is kept and simply resolves to nothing until an operator revokes
-- the key. (Cascade deletion also turned "job recreated" into a confusing
-- Unauthenticated for every client.)
ALTER TABLE api_keys DROP CONSTRAINT api_keys_job_id_fkey;
ALTER TABLE api_keys ADD COLUMN last_used_at TIMESTAMPTZ;
