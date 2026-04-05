# Практическая работа 5 — Debezium Connector + мониторинг Kafka Connect

Этот архив объединяет оба обязательных задания в одну сдачу:
1. Настройка Debezium Connector для PostgreSQL и CDC в Apache Kafka.
2. Настройка Prometheus и Grafana для мониторинга Kafka Connect и передачи данных.

## Что внутри
- `docker-compose.yml` — единый стенд: Kafka (KRaft), Kafka Connect, PostgreSQL, Prometheus, Grafana, Alertmanager, JMX exporter.
- `postgres/custom-config.conf` — PostgreSQL с `wal_level=logical` для Debezium.
- `connectors/debezium-users-orders.json` — конфигурация Debezium Connector только для таблиц `users` и `orders`.
- `sql/schema.sql` — создание таблиц `users` и `orders`.
- `sql/test_data.sql` — тестовые данные.
- `consumer/consumer.py` — Python consumer для чтения CDC-событий из Kafka и вывода в терминал.
- `consumer/requirements.txt` — зависимости Python consumer.
- `kafka-connect/Dockerfile` — Kafka Connect с JMX Prometheus Java Agent.
- `kafka-connect/kafka-connect.yml` — правила экспорта метрик Kafka Connect.
- `etc/prometheus/prometheus.yml` — скрапинг Prometheus, Kafka broker JMX и Kafka Connect.
- `etc/prometheus/alert.rules` — пример alert rule.
- `etc/alertmanager/config.yml` — минимальная конфигурация Alertmanager.
- `etc/jmx_exporter/config_kafka-0.yml` — экспорт метрик брокера Kafka.
- `grafana/provisioning/*` — автоподключение Prometheus datasource и дашбордов.
- `grafana/dashboards/connect.json` — дашборд Kafka Connect.

## Архитектура решения
- **PostgreSQL** хранит таблицы `users` и `orders` и пишет изменения в WAL.
- **Debezium Connector** в Kafka Connect читает изменения через CDC и отправляет их в Kafka.
- **Apache Kafka** хранит события в топиках `customers.public.users` и `customers.public.orders`.
- **Python consumer** читает CDC-события из Kafka и выводит их в терминал.
- **Kafka Connect JMX exporter** публикует метрики Kafka Connect на `:9876`.
- **Prometheus** собирает метрики Kafka Connect и Kafka broker.
- **Grafana** визуализирует метрики и позволяет анализировать состояние коннектора.
- **Alertmanager** принимает алерты от Prometheus.

## Предварительные условия
Перед запуском убедись, что в каталоге `./confluent-hub-components` на твоем компьютере уже есть плагины Kafka Connect:
- Debezium PostgreSQL Connector
- JDBC Connector (если он у тебя уже используется в стенде)
- File connector (если нужен для прошлых шагов)

Этот архив не включает сами внешние плагины, потому что они обычно уже скачаны отдельно и лежат в `confluent-hub-components`.

## Запуск решения
Открой терминал в каталоге архива:

```bash
cd practice5_combined
```

Подними сервисы:

```bash
docker compose up -d --build
```

Проверь статус:

```bash
docker compose ps
```

## Проверка PostgreSQL logical replication
Подключись к PostgreSQL:

```bash
docker exec -it postgres psql -h 127.0.0.1 -U postgres-user -d customers
```

Выполни:

```sql
SHOW wal_level;
SHOW max_wal_senders;
SHOW max_replication_slots;
```

Ожидается:
- `logical`
- `1`
- `1`

## Создание таблиц
С хоста выполни:

```bash
docker exec -i postgres psql -h 127.0.0.1 -U postgres-user -d customers < sql/schema.sql
```

Структуры таблиц:
- `users`
- `orders`

## Настройка Debezium Connector
Загрузи конфиг коннектора:

```bash
curl -X POST -H "Content-Type: application/json"   --data @connectors/debezium-users-orders.json   http://127.0.0.1:8083/connectors
```

Проверь статус:

```bash
curl http://127.0.0.1:8083/connectors/pg-users-orders-connector/status
```

Ожидается `RUNNING` у connector и task.

## Тестовые данные
Загрузи тестовые данные:

```bash
docker exec -i postgres psql -h 127.0.0.1 -U postgres-user -d customers < sql/test_data.sql
```

## Проверка топиков Kafka
Список топиков:

```bash
docker exec kafka-0 /opt/bitnami/kafka/bin/kafka-topics.sh   --bootstrap-server kafka-0:9092 --list
```

Ожидаются топики:
- `customers.public.users`
- `customers.public.orders`

## Чтение данных кодом и вывод в терминал
Установи зависимости:

```bash
cd consumer
python3 -m pip install -r requirements.txt
```

Запусти consumer:

```bash
python3 consumer.py
```

Consumer читает сообщения из:
- `customers.public.users`
- `customers.public.orders`

## Настройка мониторинга
### Prometheus
Открой:
- `http://127.0.0.1:9090`

В `Status -> Targets` должны быть как минимум:
- `prometheus`
- `kafka-jmx`
- `kafka-connect-host`
- `alertmanager`

### Grafana
Открой:
- `http://127.0.0.1:3001`

Логин:
- `admin`

Пароль:
- `kafka`

Datasource Prometheus и дашборд `Kafka Connect Overview` подгружаются автоматически из `grafana/provisioning`.

## Полезные метрики для анализа
### Скорость записи source records
```promql
kafka_connect_source_task_source_record_write_rate{connector="postgres-source",task="0"}
```

### Суммарное число записанных source records
```promql
kafka_connect_source_task_source_record_write_total{connector="postgres-source",task="0"}
```

### Статус Kafka Connect target
```promql
up{job="kafka-connect-host"}
```

## Пошаговая проверка работоспособности
1. `docker compose ps` — все контейнеры должны быть `Up`.
2. `SHOW wal_level;` в PostgreSQL должен вернуть `logical`.
3. Коннектор `pg-users-orders-connector` должен быть `RUNNING`.
4. После вставки строк в `users` и `orders` в Kafka должны появиться CDC-события.
5. `consumer.py` должен выводить JSON событий в терминал.
6. `http://127.0.0.1:9090/targets` должен показывать `kafka-connect-host = UP`.
7. В Grafana должны появиться графики Kafka Connect.

## Назначение каждого компонента
- **Kafka broker** — принимает и хранит события CDC.
- **PostgreSQL** — источник данных.
- **Kafka Connect** — платформа для Debezium Connector.
- **Debezium Connector** — отслеживает изменения только в `users` и `orders`.
- **Prometheus** — собирает метрики с Kafka Connect и Kafka broker.
- **Grafana** — визуализация метрик и анализ работоспособности.
- **Alertmanager** — обработка алертов.
- **Python consumer** — проверка данных из Kafka кодом на выбранном языке программирования.

## Тестовые SQL-вставки
Примеры уже включены в `sql/test_data.sql`:

```sql
INSERT INTO users (name, email) VALUES ('John Doe', 'john@example.com');
INSERT INTO users (name, email) VALUES ('Jane Smith', 'jane@example.com');
INSERT INTO users (name, email) VALUES ('Alice Johnson', 'alice@example.com');
INSERT INTO users (name, email) VALUES ('Bob Brown', 'bob@example.com');

INSERT INTO orders (user_id, product_name, quantity) VALUES (1, 'Product A', 2);
INSERT INTO orders (user_id, product_name, quantity) VALUES (1, 'Product B', 1);
INSERT INTO orders (user_id, product_name, quantity) VALUES (2, 'Product C', 5);
INSERT INTO orders (user_id, product_name, quantity) VALUES (3, 'Product D', 3);
INSERT INTO orders (user_id, product_name, quantity) VALUES (4, 'Product E', 4);
```

## Полезные команды
Проверить Kafka Connect REST:

```bash
curl http://127.0.0.1:8083
```

Посмотреть сообщения напрямую через Kafka CLI:

```bash
docker exec kafka-0 /opt/bitnami/kafka/bin/kafka-console-consumer.sh   --bootstrap-server kafka-0:9092   --topic customers.public.users   --from-beginning
```

Проверить метрики Kafka Connect:

```bash
curl http://127.0.0.1:9876
```
