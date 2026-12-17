CREATE INDEX idx_outbox_events_published_retention
    ON outbox_events (published_at, id)
    WHERE status = 'PUBLISHED'
      AND published_at IS NOT NULL;

CREATE INDEX idx_processed_events_retention
    ON processed_events (processed_at, event_id);