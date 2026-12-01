-- forge:allow-destructive: auth_sessions and auth_handoffs held browser sign-in sessions for the login broker forge scaffolded; Ranger has no browser sign-in and never configured the broker, so both tables are empty and no release reads them.
-- Drops the tables 20261125210803_create_auth_sessions created. That
-- migration stays: it is applied in every deployed database, and migrations
-- only roll forward. The release that still carries the Sessions provider
-- (v0.2.0 and earlier) builds it only when the login broker is configured,
-- which it never is, so it does not read these tables either.

DROP TABLE IF EXISTS auth_handoffs;
DROP TABLE IF EXISTS auth_sessions;
