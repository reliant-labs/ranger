-- Decide the read-only role's access to the two proto blob columns whose name
-- ("payload") reads like a credential to forge's grants lint. Neither holds a
-- secret: they are what operators most need to read when debugging routing.
COMMENT ON COLUMN assignments.payload IS 'forge:readable serialized shared.v1.Assignment (slice-to-task routing table), not a credential';
COMMENT ON COLUMN task_load_reports.payload IS 'forge:readable serialized shared.v1.LoadReport (per-slice load numbers), not a credential';
