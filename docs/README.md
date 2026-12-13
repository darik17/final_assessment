# Документация проекта

[Итоговый отчёт о прогнозировании отказов двигателей (PDF, 12 страниц)](report.pdf)

| Раздел | Документы |
| --- | --- |
| Задача и проектирование | [Требования и допущения](requirements_analysis.md), [архитектурная схема](architecture_design.md), [план и результаты экспериментов](experiment_plan.md) |
| Данные | [Подготовка данных и EDA](data_preparation.md), [историческая витрина признаков](offline_feature_store.md) |
| Модель | [Итоговая оценка FD001](../notebooks/04_final_model.ipynb), [метрики на тесте](experiments/final_test_metrics.csv), [сохранение и загрузка модели](model_artifact.md) |
| Запуск и проверка | [Docker Compose и сквозной тест](docker_deployment.md), [HTTP API](prediction_api.md), [Kafka](kafka_deployment.md), [покрытие тестами](test_coverage.md) |
