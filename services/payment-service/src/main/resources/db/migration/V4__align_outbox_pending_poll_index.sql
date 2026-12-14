DROP INDEX idx_outbox_events_pending_poll;

CREATE INDEX idx_outbox_events_pending_poll
    ON outbox_events (next_attempt_at, created_at, id)
    WHERE status = 'PENDING';