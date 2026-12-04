-- Feed events this service could not handle because of their own content (poison events).
-- They are recorded as processed so the feed moves on, and kept here with the reason so they
-- are visible and can be handled again after a fix: delete the processed_events row and move
-- the cursor back before the sequence.
CREATE TABLE parked_events (
    id bigserial PRIMARY KEY,
    event_id uuid,
    sequence bigint NOT NULL,
    type varchar(64) NOT NULL,
    order_id bigint,
    data text NOT NULL,
    reason text NOT NULL,
    parked_at timestamp(6) NOT NULL
);
CREATE INDEX idx_parked_events_event_id ON parked_events(event_id);
