CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS serving.predictions (
    session_id varchar(64) NOT NULL,
    engine_id bigint NOT NULL CHECK (engine_id > 0),
    cycle bigint NOT NULL CHECK (cycle > 0),
    readings double precision[] NOT NULL CHECK (cardinality(readings) = 24),
    response jsonb NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, engine_id, cycle)
);
