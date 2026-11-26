-- Load is balanced over a window, not one heartbeat (docs/simulation.md,
-- "Measurement noise"). task_load_reports held the latest report per task,
-- overwritten on every heartbeat, so the slicelet load source saw only the
-- last heartbeat_interval (5s by default) of load: at modest request rates
-- the sampling noise of so short a window is larger than min_imbalance, and
-- weighted-move chased it forever. It becomes a short history instead: one
-- row per reported window, pruned by the heartbeat to load_report_max_age,
-- which the load source sums over the job's load window.
ALTER TABLE task_load_reports DROP CONSTRAINT task_load_reports_pkey;
ALTER TABLE task_load_reports ADD PRIMARY KEY (job_id, task_id, window_end);
