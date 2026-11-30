-- Leased consistency, design fix 28: a row's incarnation can go A -> B -> A
-- (a zombie may supersede a replacement silent for task_ttl), so a LEASED
-- publish cannot tell from the incarnation string alone that the row it
-- read is the row it is about to make ACTIVE. Every insert and every
-- incarnation change draws a fresh value from this sequence, and the publish
-- compares it with the one the leader read.
CREATE SEQUENCE task_incarnation_seq;
ALTER TABLE tasks ADD COLUMN incarnation_seq BIGINT NOT NULL DEFAULT nextval('task_incarnation_seq');
