CREATE TABLE IF NOT EXISTS outbox (
  id         BIGSERIAL   PRIMARY KEY,
  topic      TEXT        NOT NULL,
  key        TEXT        NOT NULL,
  payload    JSONB       NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE outbox SET (autovacuum_vacuum_scale_factor = 0.0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_cost_delay = 0);
