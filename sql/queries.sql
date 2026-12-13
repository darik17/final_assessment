-- После загрузки данных командой python -m src.etl_pipeline выполните эти запросы в базе final_assessment.

-- 1. Исходные файлы, их контрольные суммы SHA-256 и количество строк в слое raw.
SELECT f.source_name,f.dataset,f.source_split,f.row_count,f.sha256
FROM raw.source_files f JOIN meta.run_sources s USING(file_id)
JOIN meta.latest_completed_run r USING(run_id)
ORDER BY f.dataset,f.source_name;

-- 2. Число строк и двигателей, заполненных пропусков и ограниченных выбросов после очистки.
SELECT c.source_split,c.ml_split,count(*) AS rows,count(DISTINCT engine_id) AS engines,
       sum(imputed_count) AS imputed_values,sum(outlier_count) AS clipped_values
FROM cleaned.observations c JOIN meta.latest_completed_run r USING(run_id)
GROUP BY c.source_split,c.ml_split ORDER BY c.source_split,c.ml_split;

-- 3. Запрос не должен вернуть двигателей, попавших одновременно в обучение и валидацию.
SELECT engine_id FROM meta.engine_splits s JOIN meta.latest_completed_run r USING(run_id)
WHERE source_split='train' GROUP BY engine_id HAVING count(DISTINCT ml_split)>1;

-- 4. Распределение классов по выборкам. Тестовые данные остаются без меток.
SELECT f.ml_split,f.is_eval_point,f.target,count(*) AS rows
FROM features.observations f JOIN meta.latest_completed_run r USING(run_id)
GROUP BY f.ml_split,f.is_eval_point,f.target ORDER BY f.ml_split,f.is_eval_point,f.target;

-- 5. Пример расчёта признаков по окну из 30 циклов для второго датчика.
SELECT e.engine_id,e.cycle,e.ml_split,
       (feature_values->>'sensor_02_last')::double precision AS sensor_02_last,
       (feature_values->>'sensor_02_mean30')::double precision AS sensor_02_mean30,
       (feature_values->>'sensor_02_std30')::double precision AS sensor_02_std30,
       (feature_values->>'sensor_02_slope30')::double precision AS sensor_02_slope30
FROM enriched.observations e JOIN meta.latest_completed_run r USING(run_id)
WHERE source_split='train' ORDER BY engine_id,cycle LIMIT 10;

-- 6. Порядок признаков и параметры масштабирования, рассчитанные на обучающей выборке.
SELECT ordinal,feature_name,selected,train_mean,train_std
FROM meta.feature_catalog c JOIN meta.latest_completed_run r USING(run_id)
ORDER BY ordinal;

-- 7. Размеры выборок для обучения и оценки модели.
SELECT count(*) AS training_windows FROM features.training;
SELECT count(*) AS validation_points FROM features.validation;
SELECT count(*) AS test_points FROM features.test_unlabelled;

-- 8. Ожидается ноль. Фактический остаточный ресурс тестовых двигателей хранится отдельно в raw.rul_final.
SELECT count(*) AS leaked_test_labels
FROM features.observations f JOIN meta.latest_completed_run r USING(run_id)
WHERE source_split='test' AND (rul IS NOT NULL OR target IS NOT NULL);
