CREATE TABLE window_results (
    courier_id   text        NOT NULL,
    window_start timestamptz NOT NULL,
    event_count  integer     NOT NULL,
    speed_total  numeric     NOT NULL,
    speed_avg    numeric     GENERATED ALWAYS AS (round(speed_total / event_count, 4)) STORED,
    PRIMARY KEY (courier_id, window_start)
);
CREATE TABLE processed_events (event_id uuid PRIMARY KEY);
CREATE TABLE late_events (
    event_id     uuid        PRIMARY KEY,
    courier_id   text        NOT NULL,
    event_time   timestamptz NOT NULL,
    speed_kmh    numeric     NOT NULL,
    window_start timestamptz NOT NULL
);
CREATE TABLE watermarks (courier_id text PRIMARY KEY, max_event_time timestamptz NOT NULL);
CREATE TABLE dead_letters (
    payload_hash text    PRIMARY KEY,
    topic        text    NOT NULL,
    partition_no integer NOT NULL,
    offset_no    bigint  NOT NULL,
    payload      bytea   NOT NULL,
    reason       text    NOT NULL
);
