CREATE TABLE processed_events (
    event_id     uuid        PRIMARY KEY,
    user_id      text        NOT NULL,
    seq          bigint      NOT NULL,
    type         text        NOT NULL,
    consumer_pod text        NOT NULL,
    topic        text        NOT NULL,
    partition    int         NOT NULL,
    "offset"     bigint      NOT NULL,
    produced_at  timestamptz NOT NULL,
    written_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    write_order  bigserial   NOT NULL
);
CREATE INDEX processed_events_user_order ON processed_events (user_id, write_order);

CREATE TABLE duplicate_attempts (
    id           bigserial PRIMARY KEY,
    event_id     uuid        NOT NULL,
    consumer_pod text        NOT NULL,
    topic        text        NOT NULL,
    partition    int         NOT NULL,
    "offset"     bigint      NOT NULL,
    at           timestamptz NOT NULL DEFAULT clock_timestamp()
);
