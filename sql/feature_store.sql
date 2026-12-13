CREATE SCHEMA IF NOT EXISTS feature_store;

-- Витрина признаков из слоя enriched без меток и остаточного ресурса.
CREATE TABLE IF NOT EXISTS feature_store.offline_observations (
    run_id uuid NOT NULL,
    source_split text NOT NULL,
    engine_id integer NOT NULL,
    cycle integer NOT NULL,
    sensor_02_last double precision NOT NULL,
    sensor_02_mean30 double precision NOT NULL,
    sensor_02_slope30 double precision NOT NULL,
    sensor_03_mean30 double precision NOT NULL,
    sensor_04_mean30 double precision NOT NULL,
    sensor_07_std30 double precision NOT NULL,
    sensor_11_last double precision NOT NULL,
    sensor_12_slope30 double precision NOT NULL,
    PRIMARY KEY (run_id, source_split, engine_id, cycle),
    FOREIGN KEY (run_id, source_split, engine_id, cycle)
        REFERENCES enriched.observations (run_id, source_split, engine_id, cycle)
        ON DELETE CASCADE
);

CREATE OR REPLACE FUNCTION feature_store.backfill(
    target_run uuid,
    first_cycle integer DEFAULT 1,
    last_cycle integer DEFAULT NULL
) RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    inserted_rows bigint;
BEGIN
    IF first_cycle IS NULL OR first_cycle < 1 OR last_cycle < first_cycle THEN
        RAISE EXCEPTION 'Неверный диапазон рабочих циклов' USING ERRCODE = '22023';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('final_assessment_etl'));
    IF NOT EXISTS (SELECT 1 FROM meta.pipeline_runs p WHERE p.run_id = target_run) THEN
        RAISE EXCEPTION 'Запуск ETL % не найден', target_run USING ERRCODE = '22023';
    END IF;

    INSERT INTO feature_store.offline_observations (
        run_id, source_split, engine_id, cycle,
        sensor_02_last, sensor_02_mean30, sensor_02_slope30,
        sensor_03_mean30, sensor_04_mean30, sensor_07_std30,
        sensor_11_last, sensor_12_slope30
    )
    SELECT e.run_id, e.source_split, e.engine_id, e.cycle,
        (e.feature_values->>'sensor_02_last')::double precision,
        (e.feature_values->>'sensor_02_mean30')::double precision,
        (e.feature_values->>'sensor_02_slope30')::double precision,
        (e.feature_values->>'sensor_03_mean30')::double precision,
        (e.feature_values->>'sensor_04_mean30')::double precision,
        (e.feature_values->>'sensor_07_std30')::double precision,
        (e.feature_values->>'sensor_11_last')::double precision,
        (e.feature_values->>'sensor_12_slope30')::double precision
    FROM enriched.observations e
    WHERE e.run_id = target_run
        AND e.cycle >= first_cycle
        AND (last_cycle IS NULL OR e.cycle <= last_cycle)
    ON CONFLICT (run_id, source_split, engine_id, cycle) DO NOTHING;

    GET DIAGNOSTICS inserted_rows = ROW_COUNT;
    RETURN inserted_rows;
END;
$$;

CREATE OR REPLACE FUNCTION feature_store.at_cycle(
    target_run uuid,
    split text,
    target_engine integer,
    requested_cycle integer
) RETURNS SETOF feature_store.offline_observations
LANGUAGE sql STABLE
AS $$
    SELECT f.*
    FROM feature_store.offline_observations f
    WHERE f.run_id = target_run
        AND f.source_split = split
        AND f.engine_id = target_engine
        AND f.cycle <= requested_cycle
    ORDER BY f.cycle DESC
    LIMIT 1
$$;
