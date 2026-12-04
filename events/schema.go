package events

// Schema is the consumed_events table Postgres writes, as the services'
// migrations create it (core-backend 20261021153000, skymail-backend
// 20261204210000): one row per event a consumer has handled, written in the
// same transaction as the handler's own writes, so a repeat delivery of the
// same (source, id) finds the row and has no second effect (CloudEvents:
// source and id together are unique). A row goes after RecordRetention.
// Ids only, no personal data.
//
// A service creates the table in its own migration, under its own schema
// history; Schema is for tests (this module's, and a service's that checks
// its migration against it).
const Schema = `CREATE TABLE IF NOT EXISTS consumed_events (
    consumer TEXT NOT NULL CHECK (length(consumer) BETWEEN 1 AND 100),
    source TEXT NOT NULL CHECK (length(source) BETWEEN 1 AND 255),
    event_id TEXT NOT NULL CHECK (length(event_id) BETWEEN 1 AND 255),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT consumed_events_pkey PRIMARY KEY (consumer, source, event_id)
);

CREATE INDEX IF NOT EXISTS consumed_events_processed_at_idx ON consumed_events (processed_at);
`
