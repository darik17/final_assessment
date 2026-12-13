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

Обычный `docker compose up --build -d` запускает PostgreSQL и HTTP API по прежней схеме. HTTP-имитатор по-прежнему можно запускать отдельно. Для передачи через Kafka используется отправитель из следующего раздела. Для обработки сообщений моделью запустите потребитель.

## Отправка показаний из PostgreSQL

Если FD001 ещё не загружен, запустите ETL. После запуска Kafka дождитесь успешного завершения `kafka-init`.

```bash
docker compose build etl
docker compose run --rm etl
docker compose --profile streaming up -d kafka kafka-init
docker compose --profile streaming wait kafka-init
```

Отправьте циклы двух двигателей из последней завершённой загрузки FD001.

```bash
docker compose --profile streaming run --rm --no-deps etl \
  python -m src.streaming.producer --engine 1 --engine 2 --session-id kafka-demo
```

Флаг `--engine` можно повторять. Без него отправитель берёт все двигатели из тестовых показаний FD001. Для двигателей № 1 и № 2 ожидается `"delivered": 80`. Если Docker требует повышенных прав, добавьте `sudo` к командам.

Каждое сообщение содержит `session_id`, `engine_id`, `cycle` и 24 показания. Ключ состоит из идентификатора сессии и номера двигателя. Он сохраняет порядок циклов двигателя в одной партиции. Отправитель публикует асинхронно и завершает работу после подтверждений брокера. Идемпотентность Kafka защищает от дубликатов при внутренних повторах отправки. Повторный запуск команды может заново опубликовать те же циклы. Для идентификации такого повтора используйте прежний `--session-id`.

Для быстрой проверки на пустом топике можно прочитать одно сообщение.

```bash
docker compose --profile streaming exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic sensor-readings --from-beginning \
  --max-messages 1 --timeout-ms 10000 --property print.key=true
```

## Обработка сообщений и запись прогнозов

Поднимите API с журналом PostgreSQL и запустите потребитель. Он работает, пока не остановить его через Ctrl+C. Флаг `--max-messages N` завершает демонстрацию после N подтверждённых сообщений.

```bash
docker compose --profile streaming up --build -d
docker compose --profile streaming run --rm --no-deps etl \
  python -m src.streaming.consumer --group sensor-predict-v1
```

Запускать отправитель можно в другом терминале. Проверьте записи для его сессии.

```bash
docker compose exec -T db psql -U assessment_owner -d final_assessment \
  -c "SELECT engine_id, count(*) AS accepted, count(*) FILTER (WHERE response->>'status' = 'ok') AS predictions FROM serving.predictions WHERE session_id = 'kafka-demo' GROUP BY engine_id ORDER BY engine_id"
docker compose --profile streaming exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --group sensor-predict-v1
```

Для новой сессии с двигателями № 1 и № 2 в журнале ожидается 80 принятых циклов и 22 прогноза. У первых 29 циклов каждого двигателя статус `insufficient_history`. Такие циклы тоже сохраняются и подтверждаются.

Потребитель работает в группе Kafka и отключает автоматическую фиксацию смещений. Он обрабатывает полученные сообщения последовательно и синхронно фиксирует смещение только после успешного ответа API с обязательной записью в PostgreSQL. Если API сохранил результат, но потребитель остановился до фиксации смещения, Kafka доставит цикл повторно. API вернёт сохранённый результат, а строка в журнале останется одна.

При ошибке API или некорректном сообщении потребитель останавливается и печатает топик, партицию и смещение. Запустите его с прежним `--group` после устранения причины. Ошибочная запись остаётся доступной для проверки, а её смещение не пропускается автоматически. Ручной запуск через `docker compose run` позволяет добавить второй экземпляр с той же группой, чтобы брокер разделил партиции между ними.
