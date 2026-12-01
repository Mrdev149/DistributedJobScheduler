CREATE TABLE outbox_event (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id BIGINT NOT NULL,
    topic VARCHAR(200) NOT NULL,
    message_key VARCHAR(200) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(10) NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW', 'SENT')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_event_new ON outbox_event (created_at, id) WHERE status = 'NEW';