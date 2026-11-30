-- Leased consistency (docs/design/leased-consistency.md): per-task lease
-- fences. Additive; EVENTUAL jobs never read these columns.
--
-- lease_fence: the min_generation the task's next lease grant carries. Only
--   ever increases.
-- fence_heartbeat_at: last_heartbeat_at when lease_fence was last raised, i.e.
--   the last grant that could still cover a generation below the fence. NULL
--   when no grant ever could (the row was inserted with its fence).
-- predecessor_heartbeat_at: the previous incarnation's last_heartbeat_at when
--   the current incarnation replaced it: the last grant any earlier process
--   under this task id could hold. NULL when there was none.
ALTER TABLE tasks
    ADD COLUMN lease_fence BIGINT NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
    ADD COLUMN fence_heartbeat_at TIMESTAMPTZ NULL,
    ADD COLUMN predecessor_heartbeat_at TIMESTAMPTZ NULL;
