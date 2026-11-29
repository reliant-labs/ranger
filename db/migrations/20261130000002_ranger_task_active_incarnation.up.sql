-- Leased consistency, review fix 17b (docs/design/leased-consistency.md):
-- the latest incarnation of a task that a published assignment listed with
-- an ACTIVE replica, written by the publishing transaction. A replacement
-- snapshots the predecessor (predecessor_heartbeat_at, fence_heartbeat_at)
-- only when the replaced incarnation is this one: an incarnation never
-- ACTIVE anywhere served nothing, so its leases need not be waited out.
ALTER TABLE tasks ADD COLUMN active_incarnation TEXT NULL;
