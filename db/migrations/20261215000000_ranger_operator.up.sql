-- The Kubernetes operator (docs/design/operator.md).

-- Job labels: key/value metadata for automation. The operator marks the jobs
-- it manages with ranger.reliantlabs.io/* labels and treats a job as its own
-- only when the owner-uid label is its RangerJob's UID (Decision 3). Syntax
-- and limits (Kubernetes label rules, at most 32) are checked at the API.
ALTER TABLE jobs ADD COLUMN labels JSONB NOT NULL DEFAULT '{}'
    CHECK (jsonb_typeof(labels) = 'object');

-- Who minted a key: "cli" for `ranger apikey create`, "apikey:<name>/<prefix>"
-- or "jwt:<subject>" for APIKeysService.CreateAPIKey, so that after a
-- credential leaks everything it minted can be found and revoked. Empty for
-- keys minted before this column existed.
ALTER TABLE api_keys ADD COLUMN created_by TEXT NOT NULL DEFAULT '';

-- ListAPIKeys(name_prefix) is how the operator finds the keys it minted for a
-- RangerJob ("rangerjob/<uid>/..."), on every reconcile.
CREATE INDEX api_keys_name_prefix_idx ON api_keys (name text_pattern_ops);
