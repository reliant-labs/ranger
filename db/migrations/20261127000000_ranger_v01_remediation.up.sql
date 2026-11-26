-- v0.1 remediation (docs/review/v0.1-review.md, M11): ListGenerations reports
-- every AssignmentStats field from the row, without decoding the payload, so
-- the two stats that were only inside the payload get their own columns.
-- Rows published before this migration read as '' and 0.
ALTER TABLE assignments ADD COLUMN balancer TEXT NOT NULL DEFAULT '';
ALTER TABLE assignments ADD COLUMN total_load DOUBLE PRECISION NOT NULL DEFAULT 0;
