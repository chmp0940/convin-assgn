-- The original index was not UNIQUE, so the database did not enforce
-- uniqueness on event_id. Two concurrent identical redeliveries could
-- both pass the application-level EventExists check and both insert,
-- producing duplicate rows and double-counted account stats.
--
-- Promote the plain index to a UNIQUE constraint. The concurrent
-- INSERT ... ON CONFLICT (event_id) DO NOTHING in the application
-- layer relies on this to be atomic.
ALTER TABLE events
    ADD CONSTRAINT events_event_id_unique UNIQUE (event_id);

-- Drop the now-redundant plain index; the UNIQUE constraint implies one.
DROP INDEX IF EXISTS idx_events_event_id;
