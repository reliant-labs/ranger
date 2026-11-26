-- Born from proto message services.jobs.v1.Job (`forge scaffold entity --from-proto`).
-- This migration is YOURS from birth: forge never re-reads the proto to
-- regenerate or edit it. Evolution is a NEW migration plus a proto edit —
-- the schema truth and the wire truth evolve on independent clocks.
CREATE TABLE jobs (
    id TEXT PRIMARY KEY CHECK (id <> ''),
    namespace TEXT NOT NULL DEFAULT '' CHECK (char_length(namespace) <= 63),
    name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 63) CHECK (name ~ '^[a-z0-9]([a-z0-9-]*[a-z0-9])?$'),
    description TEXT NOT NULL DEFAULT '',
    spec JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT (now()),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT (now())
);

-- A job is unique by (namespace, name); data-plane callers address jobs that way.
CREATE UNIQUE INDEX jobs_namespace_name_key ON jobs (namespace, name);

COMMENT ON TABLE jobs IS 'forge:unscoped: jobs are operator-administered; access is checked by API-key role in the handlers';
