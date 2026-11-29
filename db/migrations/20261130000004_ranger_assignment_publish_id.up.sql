-- Leased consistency, design fix 25: a random id per LEASED publish. After a
-- database restore one generation number can name two assignments; a task
-- gets a lease only if the generation it reports holding is stored with the
-- publish_id it reports.
ALTER TABLE assignments ADD COLUMN publish_id TEXT NULL;
