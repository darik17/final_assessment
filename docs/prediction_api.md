# HTTP API прогноза отказов

Сервис принимает показания по одному циклу. Для каждой пары `session_id` и `engine_id` хранится отдельное окно из 30 последовательных циклов.

## Запуск

Выполните из корня проекта в Python-окружении с зависимостями из `requirements.txt`.

```bash
python -m pip install -r requirements.txt
python -m src.models.forest_artifact
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```

Переменная `MODEL_PATH` задаёт путь к доверенному файлу модели. По умолчанию используется `.local/models/fd001_forest.joblib`. Модель загружается при запуске. Интерактивная документация доступна по адресу `http://127.0.0.1:8000/docs`.

| Метод | Назначение |
| --- | --- |
| `POST /predict` | Принимает один цикл и возвращает риск и предупреждение при полном окне |
| `GET /predictions/{session_id}/{engine_id}?limit=20` | Возвращает последние ответы, начиная с самого свежего |
| `GET /health` | Проверяет доступность процесса |
| `GET /ready` | Проверяет наличие загруженной модели |
| `GET /model` | Возвращает версию, длину окна, горизонт и порог |

## Пример на данных NASA

В другом терминале запустите этот код из корня проекта при работающем сервере.

```python
import httpx
import pandas as pd

from src.data.preparation import COLUMNS, SIGNALS

data = pd.read_csv("data/raw/test_FD001.txt", sep=r"\s+", names=COLUMNS)
rows = data.loc[data.engine_id == 1].head(30)
with httpx.Client(base_url="http://127.0.0.1:8000") as client:
    for row in rows.itertuples(index=False):
        response = client.post("/predict", json={
            "session_id": "fd001-demo",
            "engine_id": int(row.engine_id),
            "cycle": int(row.cycle),
            "readings": {name: float(getattr(row, name)) for name in SIGNALS},
        })
        response.raise_for_status()
        print(response.json())
```

До заполнения окна статус равен `insufficient_history`, а поля `risk` и `warning` равны `null`. При пропуске цикла начинается новое окно. Точный повтор возвращает прежний ответ. Изменение принятого цикла или запоздавший цикл получает HTTP 409, некорректный запрос — HTTP 422, отсутствие модели — HTTP 503.

## Хранение прогнозов

Docker Compose подключает API к PostgreSQL. При прямом запуске Uvicorn задайте `PREDICTION_DATABASE_URL` для того же режима. У пользователя базы должны быть права создать схему `serving` и таблицу `serving.predictions`. Для уже настроенной локальной PostgreSQL из корня проекта:

```bash
source .local/pg-env.sh
export PREDICTION_DATABASE_URL="$DATABASE_URL"
python -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
```

Для каждой пары «сессия и двигатель» запросы обрабатываются последовательно в транзакции. При следующем запросе API собирает окно из последних записей журнала. После перезапуска точные повторы возвращают сохранённый результат. Отклонённые циклы в журнал не записываются. `/ready` проверяет доступность журнала. `GET /predictions/{session_id}/{engine_id}` возвращает сохранённые результаты.

При прямом запуске без `PREDICTION_DATABASE_URL` окно и журнал хранятся в памяти одного процесса. Размер журнала растёт по мере поступления записей. На независимой оценке Recall модели составил 80% при цели 85%.

Чтобы проверить восстановление истории, задайте `TEST_PREDICTION_DATABASE_URL` для отдельной тестовой PostgreSQL и выполните `python -m pytest tests/test_prediction_store.py`.

## Проверка на FD001

Последние прогнозы по всем 100 тестовым двигателям совпали с результатами итоговой оценки. В локальном прогоне через FastAPI TestClient измерено 1 000 запросов с полным окном после 100 прогревочных запросов с прогнозом. Медиана составила 8,77 мс, p95 — 12,78 мс, максимум — 20,26 мс. Замер относится к режиму с журналом в памяти. Он включает обработку HTTP-запроса внутри процесса и прогноз. TCP, запись в PostgreSQL и параллельные клиенты в этом замере отсутствуют.
