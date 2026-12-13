# Локальный запуск через Docker Compose

Нужны запущенный Docker Engine, плагин Docker Compose и файлы NASA в `data/raw/`. Выполните команды из корня проекта.

```bash
docker compose config --quiet
docker compose up --build -d
docker compose ps -a
```

| Сервис | Назначение |
| --- | --- |
| `db` | PostgreSQL 16 с отдельным томом данных |
| `etl` | Однократно загружает файлы NASA в PostgreSQL и сохраняет выгрузки FD001 |
| `train` | Однократно обучает модель FD001 и сохраняет её в том `models` |
| `api` | Загружает модель после завершения `train` и сохраняет запросы и прогнозы в PostgreSQL |

Нормальное состояние `etl` и `train` после выполнения — `Exited (0)`. Сервисы `db` и `api` продолжают работать. Проверки готовности управляют порядком запуска. [Документация Docker Compose](https://docs.docker.com/compose/how-tos/startup-order/)

## Проверка

```bash
docker compose logs etl train
curl --fail http://127.0.0.1:8000/ready
curl --fail http://127.0.0.1:8000/model
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U assessment_owner -d final_assessment < sql/queries.sql
```

После завершения ETL для FD001 в слое признаков ожидается 27 927 окон. Документация запросов доступна по адресу `http://127.0.0.1:8000/docs`. Пример последовательной отправки циклов приведён в [инструкции к API](prediction_api.md).

## Настройки и остановка

API доступен на локальном адресе `127.0.0.1`. При занятом порте выполните `COMPOSE_API_PORT=8001 docker compose up --build -d` и используйте порт 8001 при проверке. PostgreSQL доступен внутри сети Compose, поэтому системная база проекта может работать независимо. `COMPOSE_DB_PASSWORD` задаёт пароль контейнерной базы при первом создании тома. Значение по умолчанию предназначено для локальной разработки.

```bash
docker compose down
```

Именованные тома сохраняют базу, выгрузки ETL и модель между запусками. API восстанавливает окно показаний из журнала PostgreSQL. Перезапуск контейнера API сохраняет возможность продолжить ту же сессию.
