-- Каждый слой хранится в отдельной схеме PostgreSQL. Поле run_id разделяет данные разных запусков.
CREATE TABLE IF NOT EXISTS meta.cleaning_parameters (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    signal text NOT NULL,
    median double precision NOT NULL,
    lower_bound double precision,
    upper_bound double precision,
    PRIMARY KEY (run_id, signal)
);
CREATE TABLE IF NOT EXISTS meta.feature_catalog (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    ordinal integer NOT NULL,
    feature_name text NOT NULL,
    selected boolean NOT NULL,
    train_mean double precision NOT NULL,
    train_std double precision NOT NULL CHECK (train_std >= 0),
    PRIMARY KEY (run_id, ordinal),
    UNIQUE (run_id, feature_name)
);
CREATE TABLE IF NOT EXISTS meta.engine_splits (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    source_split text NOT NULL,
    engine_id integer NOT NULL,
    ml_split text NOT NULL CHECK (ml_split IN ('train', 'validation', 'test')),
    eval_cycle integer,
    PRIMARY KEY (run_id, source_split, engine_id)
);
CREATE TABLE IF NOT EXISTS cleaned.observations (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    source_split text NOT NULL,
    engine_id integer NOT NULL CHECK (engine_id > 0),
    cycle integer NOT NULL CHECK (cycle > 0),
    file_id bigint NOT NULL,
    source_line integer NOT NULL,
    ml_split text NOT NULL CHECK (ml_split IN ('train', 'validation', 'test')),
    rul integer,
    target smallint CHECK (target IN (0, 1)),
    is_eval_point boolean NOT NULL,
    imputed_count integer NOT NULL CHECK (imputed_count >= 0),
    outlier_count integer NOT NULL CHECK (outlier_count >= 0),
    setting_1 double precision NOT NULL,
    setting_2 double precision NOT NULL,
    setting_3 double precision NOT NULL,
    sensor_01 double precision NOT NULL,
    sensor_02 double precision NOT NULL,
    sensor_03 double precision NOT NULL,
    sensor_04 double precision NOT NULL,
    sensor_05 double precision NOT NULL,
    sensor_06 double precision NOT NULL,
    sensor_07 double precision NOT NULL,
    sensor_08 double precision NOT NULL,
    sensor_09 double precision NOT NULL,
    sensor_10 double precision NOT NULL,
    sensor_11 double precision NOT NULL,
    sensor_12 double precision NOT NULL,
    sensor_13 double precision NOT NULL,
    sensor_14 double precision NOT NULL,
    sensor_15 double precision NOT NULL,
    sensor_16 double precision NOT NULL,
    sensor_17 double precision NOT NULL,
    sensor_18 double precision NOT NULL,
    sensor_19 double precision NOT NULL,
    sensor_20 double precision NOT NULL,
    sensor_21 double precision NOT NULL,
    PRIMARY KEY (run_id, source_split, engine_id, cycle),
    FOREIGN KEY (file_id, source_line) REFERENCES raw.observations (file_id, source_line),
    CHECK ((source_split = 'train' AND rul >= 0 AND target IS NOT NULL AND rul IS NOT NULL AND ml_split IN ('train', 'validation'))
        OR (source_split = 'test' AND ml_split = 'test' AND rul IS NULL AND target IS NULL))
);
CREATE TABLE IF NOT EXISTS enriched.observations (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    source_split text NOT NULL,
    engine_id integer NOT NULL,
    cycle integer NOT NULL,
    ml_split text NOT NULL,
    rul integer,
    target smallint,
    is_eval_point boolean NOT NULL,
    window_size integer NOT NULL CHECK (window_size = 30),
    feature_values jsonb NOT NULL CHECK (jsonb_typeof(feature_values) = 'object'),
    PRIMARY KEY (run_id, source_split, engine_id, cycle),
    FOREIGN KEY (run_id, source_split, engine_id, cycle)
        REFERENCES cleaned.observations (run_id, source_split, engine_id, cycle),
    CHECK (source_split <> 'test' OR (rul IS NULL AND target IS NULL))
);
CREATE TABLE IF NOT EXISTS features.observations (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    source_split text NOT NULL,
    engine_id integer NOT NULL,
    cycle integer NOT NULL,
    ml_split text NOT NULL,
    rul integer,
    target smallint,
    is_eval_point boolean NOT NULL,
    feature_count integer NOT NULL CHECK (feature_count > 0),
    feature_values jsonb NOT NULL CHECK (jsonb_typeof(feature_values) = 'object'),
    model_input double precision[] NOT NULL,
    PRIMARY KEY (run_id, source_split, engine_id, cycle),
    FOREIGN KEY (run_id, source_split, engine_id, cycle)
        REFERENCES enriched.observations (run_id, source_split, engine_id, cycle),
    CHECK (cardinality(model_input) = feature_count),
    CHECK (array_position(model_input, NULL) IS NULL),
    CHECK (source_split <> 'test' OR (rul IS NULL AND target IS NULL))
);
CREATE INDEX IF NOT EXISTS features_split_idx ON features.observations (run_id, ml_split, is_eval_point);

CREATE OR REPLACE VIEW meta.latest_completed_run AS
SELECT run_id, dataset, config, completed_at, report
FROM meta.pipeline_runs WHERE completed_at IS NOT NULL
ORDER BY completed_at DESC LIMIT 1;

CREATE OR REPLACE VIEW features.training AS
SELECT f.* FROM features.observations f JOIN meta.latest_completed_run r USING (run_id)
WHERE f.ml_split = 'train';
CREATE OR REPLACE VIEW features.validation AS
SELECT f.* FROM features.observations f JOIN meta.latest_completed_run r USING (run_id)
WHERE f.ml_split = 'validation' AND f.is_eval_point;
CREATE OR REPLACE VIEW features.test_unlabelled AS
SELECT f.* FROM features.observations f JOIN meta.latest_completed_run r USING (run_id)
WHERE f.ml_split = 'test' AND f.is_eval_point;
