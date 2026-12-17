-- What a job's leader reports about its loop, written with each lease
-- renewal (store.RenewLease) and read by GetJobStatus, so a frozen job is
-- visible from any replica without Prometheus (issue #31,
-- docs/design/leader-visibility.md). Times are the database's: the leader
-- sends ages, never its own clock. Taking the lease (AcquireLease) clears
-- them: a new leader reports its own loop.
ALTER TABLE job_leases
    ADD COLUMN reported_at TIMESTAMPTZ,
    -- LEASED jobs: when the leader's quarantine ends (NULL: none), and why it
    -- began (takeover, regression, start_over, tombstone).
    ADD COLUMN quarantined_until TIMESTAMPTZ,
    ADD COLUMN quarantine_reason TEXT NOT NULL DEFAULT '',
    -- The leader's last step: when it ended and its outcome (published,
    -- unchanged, or why it decided nothing).
    ADD COLUMN last_step_at TIMESTAMPTZ,
    ADD COLUMN last_step_outcome TEXT NOT NULL DEFAULT '',
    -- When the leader last decided (published, or found nothing to change).
    ADD COLUMN last_progress_at TIMESTAMPTZ;
