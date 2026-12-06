# Проект 8-го спринта: потоковая обработка данных

Автор: Лозовой Кирилл Вадимович.

## Задача

Сервис агрегатора доставки отправляет уведомления о действующих акциях только клиентам, подписанным на соответствующий ресторан. Поток кампаний поступает из Kafka; статичные сведения о подписчиках читаются из PostgreSQL. Результат сохраняется в PostgreSQL для сбора обратной связи и отправляется в выходной топик Kafka для сервиса уведомлений.

## Архитектура

```mermaid
flowchart TD
    K[Входной топик Kafka] --> P[Десериализация JSON]
    P --> F[Проверка полей и срока акции]
    S[(PostgreSQL: subscribers_restaurants)] --> J[Inner join по restaurant_id]
    F --> J
    J --> T[Добавление trigger_datetime_created]
    T --> C[foreachBatch: persist]
    C --> D[(PostgreSQL: subscribers_feedback)]
    C --> O[JSON без feedback]
    O --> R[Выходной топик Kafka]
    D --> U[unpersist]
    R --> U
```

В одном микробатче вычисляется итоговый датафрейм, кешируется в MEMORY_AND_DISK, затем записывается в обе системы. Освобождение кеша выполняется в finally. В PostgreSQL feedback изначально NULL; в Kafka отправляется только value с JSON без feedback и служебного id. Время — Unix timestamp в секундах, срок акции проверяется включительно на момент обработки. Некорректные сообщения с отсутствующими обязательными полями отбрасываются; повторяющиеся пары подписчик–ресторан устраняются.

## Структура

- `src/scripts/project.py` — основное Spark Structured Streaming приложение.
- `src/scripts/kafka_config.py` — параметры Kafka и уникальная consumer group.
- `src/scripts/kafka-env.sh` — интерактивный ввод персональных параметров.
- `src/sql/init_db.sql` — создание таблиц и 10 учебных подписок.
- `src/dags/` — сохранённый каталог шаблона; Airflow в этом задании не используется.
- `.gitignore` — исключение сертификатов, логов, checkpoint и локальных данных.

## Запуск

Python 3.9.2, Spark 3.3.0, Scala 2.12, Java 11, PostgreSQL 13, kcat. Учебный Docker-образ предоставляет нужное окружение. Kafka-коннектор 3.3.0 и PostgreSQL JDBC 42.4.0 загружаются Spark.

На компьютере (если контейнер уже создан, используйте docker start sprint-stream вместо повторного docker run):

```bash
mkdir -p ~/sprint-stream-work/certs
cd ~/sprint-stream-work
git clone https://github.com/qq2life/de-project-sprint-8.git
cp de-project-sprint-8/src/scripts/project.py de-project-sprint-8/src/scripts/kafka_config.py de-project-sprint-8/src/scripts/kafka-env.sh .
cp de-project-sprint-8/src/sql/init_db.sql .
docker pull --platform linux/amd64 cr.yandex/crp10b0j4b07oirst61i/sprint-8:latest
docker run -d --name sprint-stream --platform linux/amd64 --mount type=bind,source="$(pwd)",target=/workspace cr.yandex/crp10b0j4b07oirst61i/sprint-8:latest
```

Получите персональную Kafka через сервис Практикума https://infra.education-services.ru/activate/de-kafka. Скачайте cluster-ca.crt в рабочий каталог certs. Названия топиков и префикс группы берите непосредственно из карточки, а не формируйте самостоятельно.

Подключитесь через VS Code Dev Containers к sprint-stream и откройте /workspace либо выполните docker exec -it sprint-stream bash. Все следующие команды выполняются внутри контейнера.

```bash
cd /workspace
source /workspace/kafka-env.sh
keytool -importcert -noprompt -alias stream-kafka-ca -file "$KAFKA_CA_LOCATION" -keystore /workspace/certs/kafka-truststore.jks -storetype JKS -storepass changeit
pg_isready -h localhost -p 5432
PGPASSWORD=jovyan psql -h localhost -p 5432 -U jovyan -d de -v ON_ERROR_STOP=1 -f /workspace/init_db.sql
python3 /workspace/project.py
```

Импорт CA выполняется один раз для данного сертификата. changeit — пароль публичного truststore; jovyan/jovyan — локальные учебные реквизиты PostgreSQL. Персональные пароли Kafka не сохраняются в репозитории. Не публикуйте необработанные логи Spark. В каждом новом терминале загрузите переменные через source /workspace/kafka-env.sh.

## Проверка

После запуска приложения откройте другой терминал контейнера, загрузите переменные и отправьте одну активную кампанию с уникальным UUID:

```bash
source /workspace/kafka-env.sh
python3 -c 'import json,time,uuid; t=int(time.time()); print("campaign_test:"+json.dumps({"restaurant_id":"123e4567-e89b-12d3-a456-426614174000","adv_campaign_id":str(uuid.uuid4()),"adv_campaign_content":"Discount 20%","adv_campaign_owner":"Ivanov Ivan Ivanovich","adv_campaign_owner_contact":"iiivanov@restaurant.ru","adv_campaign_datetime_start":t-3600,"adv_campaign_datetime_end":t+86400,"datetime_created":t}))' > /workspace/test-campaign.txt
cat /workspace/test-campaign.txt
kafkacat -P -b "$KAFKA_BOOTSTRAP_SERVERS" -X security.protocol=SASL_SSL -X sasl.mechanisms=SCRAM-SHA-512 -X sasl.username="$KAFKA_USERNAME" -X sasl.password="$KAFKA_PASSWORD" -X ssl.ca.location="$KAFKA_CA_LOCATION" -t "$KAFKA_INPUT_TOPIC" -K: < /workspace/test-campaign.txt
```

Сверьте adv_campaign_id из отправленного сообщения с результатами обоих стоков:

```bash
PGPASSWORD=jovyan psql -h localhost -p 5432 -U jovyan -d de -c "SELECT adv_campaign_id, count(*) AS total_rows, count(DISTINCT client_id) AS unique_clients, count(feedback) AS filled_feedback FROM public.subscribers_feedback GROUP BY adv_campaign_id;"
kafkacat -C -b "$KAFKA_BOOTSTRAP_SERVERS" -X security.protocol=SASL_SSL -X sasl.mechanisms=SCRAM-SHA-512 -X sasl.username="$KAFKA_USERNAME" -X sasl.password="$KAFKA_PASSWORD" -X ssl.ca.location="$KAFKA_CA_LOCATION" -t "$KAFKA_OUTPUT_TOPIC" -o beginning -e > /workspace/output-test.jsonl
python3 -c 'import json,collections; rows=[json.loads(line) for line in open("/workspace/output-test.jsonl") if line.strip()]; print("Total:",len(rows)); print("Campaigns:",dict(collections.Counter(r["adv_campaign_content"] for r in rows))); print("Duplicates:",len(rows)-len({(r["adv_campaign_id"],r["client_id"]) for r in rows})); print("Messages with feedback:",sum("feedback" in r for r in rows))'
```

Для новой кампании первого ресторана ожидается 9 записей и 9 сообщений. Счётчики всего топика могут включать предыдущие тесты. Для дополнительных проверок измените restaurant_id на UUID с окончанием 4001 (один подписчик) или новый UUID (нет подписчиков), либо задайте прошедший/будущий интервал. Каждый сценарий должен иметь новый adv_campaign_id.

### Фактические результаты от 06.12.2026

Локальный запуск в учебном контейнере на Mac Apple Silicon (linux/amd64).

| Сценарий | Ожидалось | Получено |
|---|---:|---:|
| Активная акция первого ресторана | 9 | 9 |
| Активная акция второго ресторана | 1 | 1 |
| Просроченная акция | 0 | 0 |
| Будущая акция | 0 | 0 |
| Ресторан без подписчиков | 0 | 0 |
| Повторная запись завершённого микробатча после перезапуска | 0 | 0 |

Всего: 10 строк PostgreSQL и 10 сообщений Kafka. У первой кампании 9 уникальных получателей, заполненных feedback — 0. Автоматическая проверка выходного топика показала 0 дублей по (adv_campaign_id, client_id) и 0 сообщений с feedback.

```text
Batch 0: PostgreSQL saved 9 rows
Batch 0: Kafka sent 9 messages
Batch 1: PostgreSQL saved 1 rows
Batch 1: Kafka sent 1 messages

Total: 10
Campaigns: {'Discount 20%': 9, 'Active second restaurant': 1}
Duplicates: 0
Messages with feedback: 0
```

## Восстановление и ограничения

Checkpoint находится в /workspace/checkpoints/restaurant_stream и сохраняется между запусками. При первом запуске читаются доступные сообщения с earliest, а при последующих — с позиции checkpoint. Не запускайте несколько экземпляров с одним checkpoint. Не удаляйте checkpoint при обычном перезапуске.

Запись PostgreSQL и Kafka не является единой транзакцией. При сбое между стоками возможна повторная запись микробатча; checkpoint не обеспечивает сквозную exactly-once для двух независимых систем. В тесте обычного перезапуска завершённый микробатч не продублировался. Для промышленной реализации потребуется идемпотентность стоков либо transactional outbox.
