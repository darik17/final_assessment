-- Схемы проекта. Скрипт сохраняет все существующие таблицы в схеме public.
CREATE SCHEMA IF NOT EXISTS meta;
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS cleaned;
CREATE SCHEMA IF NOT EXISTS enriched;
CREATE SCHEMA IF NOT EXISTS features;

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id uuid PRIMARY KEY,
    dataset text NOT NULL,
    config jsonb NOT NULL,
    completed_at timestamptz,
    report jsonb
);
CREATE TABLE IF NOT EXISTS raw.source_files (
    file_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name text NOT NULL,
    dataset text NOT NULL,
    source_split text NOT NULL CHECK (source_split IN ('train', 'test', 'rul')),
    sha256 text NOT NULL CHECK (length(sha256) = 64),
    row_count integer NOT NULL CHECK (row_count > 0),
    loaded_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_name, sha256)
);
CREATE TABLE IF NOT EXISTS meta.run_sources (
    run_id uuid REFERENCES meta.pipeline_runs NOT NULL,
    file_id bigint REFERENCES raw.source_files NOT NULL,
    PRIMARY KEY (run_id, file_id)
);
CREATE TABLE IF NOT EXISTS raw.observations (
    file_id bigint REFERENCES raw.source_files NOT NULL,
    source_line integer NOT NULL,
    raw_line text NOT NULL,
    engine_id double precision,
    cycle double precision,
    setting_1 double precision,
    setting_2 double precision,
    setting_3 double precision,
    sensor_01 double precision,
    sensor_02 double precision,
    sensor_03 double precision,
    sensor_04 double precision,
    sensor_05 double precision,
    sensor_06 double precision,
    sensor_07 double precision,
    sensor_08 double precision,
    sensor_09 double precision,
    sensor_10 double precision,
    sensor_11 double precision,
    sensor_12 double precision,
    sensor_13 double precision,
    sensor_14 double precision,
    sensor_15 double precision,
    sensor_16 double precision,
    sensor_17 double precision,
    sensor_18 double precision,
    sensor_19 double precision,
    sensor_20 double precision,
    sensor_21 double precision,
    PRIMARY KEY (file_id, source_line)
);
-- Фактические значения остаточного ресурса хранятся отдельно и не входят в признаки тестовой выборки.
CREATE TABLE IF NOT EXISTS raw.rul_final (
    file_id bigint REFERENCES raw.source_files NOT NULL,
    engine_id integer NOT NULL,
    rul integer NOT NULL CHECK (rul >= 0),
    raw_line text NOT NULL,
    PRIMARY KEY (file_id, engine_id)
);
