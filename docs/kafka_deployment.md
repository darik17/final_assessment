# Kafka для потока показаний

Профиль Compose `streaming` запускает один брокер Apache Kafka 4.1.1 в режиме KRaft. Брокер доступен другим контейнерам по адресу `kafka:9092`. Порт брокера остаётся внутри сети Compose. Kafka хранит данные в томе `kafka_data`. Конфигурация рассчитана на локальную демонстрацию с одним брокером и одним экземпляром каждой партиции. [Пример конфигурации Apache Kafka](https://github.com/apache/kafka/blob/4.1.1/docker/examples/docker-compose-files/single-node/plaintext/docker-compose.yml)

## Запуск и проверка

Запустите брокер и создание топика из корня проекта.

```bash
docker compose --profile streaming up -d kafka kafka-init
docker compose --profile streaming ps -a kafka kafka-init
docker compose --profile streaming logs kafka-init
docker compose --profile streaming exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --describe --topic sensor-readings
```

После запуска брокер должен иметь статус `healthy`. После успешного создания топика `kafka-init` завершится со статусом `Exited (0)`. В описании топика ожидаются три партиции и фактор репликации 1. Повторный запуск команды создания сохраняет существующий топик.

Обычный `docker compose up --build -d` запускает PostgreSQL и HTTP API по прежней схеме. Пока имитатор отправляет показания прямо в API. Отправка показаний в Kafka и чтение топика будут подключены отдельными коммитами.
