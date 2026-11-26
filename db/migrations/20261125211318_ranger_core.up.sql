-- Ranger's control-plane state beyond the jobs table. See
-- docs/design/architecture.md ("Data model") for why each table is shaped
-- the way it is. None of these is a forge entity: they are written only by
-- the control plane's own code (internal/store), never by generated CRUD.

-- tasks: one row per (job, task). Liveness is derived, not stored:
-- last_heartbeat_at > now() - the job's task_ttl.
CREATE TABLE tasks (
    job_id            TEXT        NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    task_id           TEXT        NOT NULL CHECK (task_id <> ''),
    incarnation       TEXT        NOT NULL CHECK (incarnation <> ''),
    address           TEXT        NOT NULL DEFAULT '',
    capacity          DOUBLE PRECISION NOT NULL DEFAULT 1 CHECK (capacity > 0),
    zone              TEXT        NOT NULL DEFAULT '',
    labels            JSONB       NOT NULL DEFAULT '{}',
    state             TEXT        NOT NULL DEFAULT 'ACTIVE' CHECK (state IN ('ACTIVE', 'DRAINING')),
    applied_generation BIGINT     NOT NULL DEFAULT 0,
    registered_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, task_id)
);

CREATE INDEX tasks_job_heartbeat_idx ON tasks (job_id, last_heartbeat_at);

COMMENT ON TABLE tasks IS 'forge:no-entity';

-- task_load_reports: the latest load report per task (not a history).
-- payload is a serialized shared.v1.LoadReport.
CREATE TABLE task_load_reports (
    job_id       TEXT        NOT NULL,
    task_id      TEXT        NOT NULL,
    generation   BIGINT      NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end   TIMESTAMPTZ NOT NULL,
    payload      BYTEA       NOT NULL,
    reported_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, task_id),
    FOREIGN KEY (job_id, task_id) REFERENCES tasks (job_id, task_id) ON DELETE CASCADE
);

COMMENT ON TABLE task_load_reports IS 'forge:no-entity';

-- assignments: one row per published generation. payload is a serialized
-- shared.v1.Assignment. (job_id, generation) being the primary key is the
-- compare-and-swap: two writers of the same next generation cannot both win.
CREATE TABLE assignments (
    job_id      TEXT             NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    generation  BIGINT           NOT NULL CHECK (generation > 0),
    payload     BYTEA            NOT NULL,
    imbalance   DOUBLE PRECISION NOT NULL DEFAULT 0,
    key_churn   DOUBLE PRECISION NOT NULL DEFAULT 0,
    slice_count INTEGER          NOT NULL DEFAULT 0,
    task_count  INTEGER          NOT NULL DEFAULT 0,
    reason      TEXT             NOT NULL DEFAULT '',
    leader      TEXT             NOT NULL DEFAULT '',
    epoch       BIGINT           NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, generation)
);

COMMENT ON TABLE assignments IS 'forge:no-entity';

-- job_leases: which control-plane replica drives each job. epoch increases on
-- every change of holder and fences assignment writes: a deposed leader's
-- INSERT INTO assignments finds its epoch stale and writes nothing.
CREATE TABLE job_leases (
    job_id     TEXT        PRIMARY KEY REFERENCES jobs (id) ON DELETE CASCADE,
    holder     TEXT        NOT NULL,
    epoch      BIGINT      NOT NULL DEFAULT 1,
    expires_at TIMESTAMPTZ NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE job_leases IS 'forge:no-entity';

-- api_keys: credentials for data-plane callers (slicelets, clerks) and
-- operators. Only the hash is stored (forge/pkg/apikey); the plaintext is
-- shown once at creation. job_id scopes a dataplane key to one job; NULL
-- means every job.
CREATE TABLE api_keys (
    prefix      TEXT        PRIMARY KEY,
    key_hash    TEXT        NOT NULL,
    name        TEXT        NOT NULL DEFAULT '',
    role        TEXT        NOT NULL CHECK (role IN ('admin', 'dataplane')),
    job_id      TEXT        REFERENCES jobs (id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ,
    revoked_at  TIMESTAMPTZ
);

COMMENT ON TABLE api_keys IS 'forge:no-entity';
COMMENT ON COLUMN api_keys.key_hash IS 'forge:secret';
