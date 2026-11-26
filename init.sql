CREATE TABLE IF NOT EXISTS events (
    id          BIGSERIAL PRIMARY KEY,
    event_id    UUID UNIQUE NOT NULL,
    user_id     TEXT NOT NULL,
    seq         INT  NOT NULL,
    event_type  TEXT NOT NULL,
    produced_at TIMESTAMPTZ NOT NULL,
    pod_name    TEXT NOT NULL,
    topic       TEXT NOT NULL,
    partition   INT  NOT NULL,
    "offset"      BIGINT NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_events_user_id_order ON events(user_id, id);

CREATE TABLE IF NOT EXISTS dedup_counter (
    id    INT PRIMARY KEY DEFAULT 1,
    count BIGINT NOT NULL DEFAULT 0
);
INSERT INTO dedup_counter (id, count) VALUES (1, 0) ON CONFLICT DO NOTHING;