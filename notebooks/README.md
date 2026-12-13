# Ноутбуки

| Ноутбук | Содержимое |
| --- | --- |
| [01_data_preparation.ipynb](01_data_preparation.ipynb) | Разведочный анализ, очистка и подготовка данных FD001 |
| [02_baseline_model.ipynb](02_baseline_model.ipynb) | Логистическая регрессия, настройка порога на валидации и анализ ошибок |
| [03_model_experiments.ipynb](03_model_experiments.ipynb) | Сравнение логистической регрессии, Random Forest, Gradient Boosting и CatBoost. Подбор параметров с разбиением по двигателям |
| [04_final_model.ipynb](04_final_model.ipynb) | Оценка Random Forest и базовой модели на официальном тесте. Проверка задержки |

В ноутбуках сохранены результаты выполненных расчётов. Для повторного запуска выбери в Jupyter ядро Python 3.13 с зависимостями из `requirements.txt` и открывай ноутбуки из проекта. В ноутбуке 01 вычисления выполняются по локальным файлам FD001. Скрипты рабочего ETL используют PostgreSQL. [Подготовка данных](../docs/data_preparation.md)
