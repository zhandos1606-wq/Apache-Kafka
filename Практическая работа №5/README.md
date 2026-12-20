# Практическая работа 5 - интеграция PostgreSQL с Kafka через Kafka Connect и Debezium

## 1. Описание проекта
В данной практической работе настроена интеграция PostgreSQL с Apache Kafka через Kafka Connect и Debezium. Для передачи изменений используется механизм Change Data Capture (CDC).

В проекте используются две таблицы:
- `users` - информация о пользователях;
- `orders` - информация о заказах пользователей.

Debezium сначала получает первоначальные данные из таблиц (Snapshot), после чего отслеживает новые изменения через журнал транзакций PostgreSQL (WAL) и отправляет события в Kafka.

Также настроен мониторинг Kafka Connect с помощью Prometheus и Grafana. Для получения метрик используется JMX Exporter.

## 2. Используемые технологии
- PostgreSQL 16
- Apache Kafka 3.7.x
- ZooKeeper
- Kafka Connect
- Debezium PostgreSQL Connector 2.7.3.Final
- Python
- confluent-kafka
- Prometheus
- JMX Exporter
- Grafana
- Docker Compose
- Kafka UI

## 3. Архитектура проекта
PostgreSQL используется как источник данных. Debezium подключается к базе через Kafka Connect, получает изменения из WAL и отправляет их в Kafka.

Общий процесс:
1. PostgreSQL хранит данные в таблицах `users` и `orders`.
2. Debezium выполняет первоначальный Snapshot этих таблиц.
3. После Snapshot Debezium продолжает читать изменения через WAL.
4. События отправляются в отдельные Kafka-топики.
5. Python Consumer читает сообщения из обоих топиков и выводит их в терминал.
6. JMX Exporter предоставляет метрики Kafka Connect, Prometheus собирает их, а Grafana отображает на Dashboard.

Используемые Kafka-топики:
- `customers.public.users`
- `customers.public.orders`

## 4. Структура проекта
Назначение основных файлов и папок:
- `docker-compose.yaml` - запуск и настройка инфраструктуры;
- `postgres/custom-config.conf` - настройки PostgreSQL для работы с WAL;
- `debezium/postgres-connector.json` - конфигурация Debezium PostgreSQL Connector;
- `consumer/consumer.py` - Python Consumer для чтения событий из Kafka;
- `consumer/requirements.txt` - зависимости Python-проекта;
- `kafka-connect/kafka-connect.yml` - правила экспорта JMX-метрик;
- `kafka-connect/jmx_prometheus_javaagent-0.15.0.jar` - JMX Prometheus Exporter;
- `prometheus/prometheus.yml` - настройки сбора метрик;
- `grafana/dashboards/connect.json` - Dashboard Kafka Connect;
- `grafana/provisioning/` - настройки Grafana;
- `screenshots/` - скриншоты выполненных этапов.

## 5. Развёртывание инфраструктуры
Инфраструктура запускается с помощью Docker Compose. В проект входят ZooKeeper, три Kafka-брокера, PostgreSQL, Kafka Connect с Debezium, Kafka UI, Prometheus и Grafana.

### 5.1. Проверка конфигурации и запуск
В корневой папке проекта выполнить команды (PowerShell или терминал редактора кода):

- Проверить конфигурацию: `docker compose config --quiet`
- Запустить контейнеры: `docker compose up -d`
- Проверить состояние контейнеров: `docker compose ps`

[![config-check+docker-up](screenshots/config-check+docker-up.png)](screenshots/config-check+docker-up.png)

[![docker-ps](screenshots/docker%20ps.png)](screenshots/docker%20ps.png)

### 5.2. Доступ к сервисам
После запуска сервисы доступны по адресам:
- Kafka UI - `http://localhost:8085`;
- Kafka Connect REST API - `http://localhost:8083`;
- Prometheus - `http://localhost:9090`;
- Grafana - `http://localhost:3000`;
- PostgreSQL - `localhost:5432`.

Для подключения к Grafana используются учётные данные, заданные в Docker Compose (`admin` / `admin`).

### 5.3. Проверка PostgreSQL и Kafka Connect
Проверка настроек PostgreSQL:

```sql
SHOW listen_addresses;
SHOW wal_level;
SHOW max_wal_senders;
SHOW max_replication_slots;
```

Для Debezium важно, чтобы `wal_level` имел значение `logical`.

[![postgres-settings-check](screenshots/postgre-settings-check.png)](screenshots/postgre-settings-check.png)

Проверка Kafka Connect и установленного Debezium Connector:

```powershell
curl.exe http://localhost:8083/
curl.exe http://localhost:8083/connector-plugins
```

В списке плагинов должен присутствовать `io.debezium.connector.postgresql.PostgresConnector`.

[![settings-check](screenshots/settings-check_kafka-connect+debezuim.png)](screenshots/settings-check_kafka-connect+debezuim.png)

## 6. Подготовка PostgreSQL
Для работы Debezium создан отдельный пользователь `debezium`, две таблицы и Publication, в которую включены только необходимые таблицы.

### 6.1. Подключение к базе данных
Подключение к PostgreSQL выполняется через `psql` внутри контейнера:

```powershell
docker exec -it postgres psql -U postgres-user -d customers
```

### 6.2. Создание пользователя Debezium
```sql
CREATE ROLE debezium
WITH LOGIN REPLICATION PASSWORD 'debezium-pw';
```

Пользователь используется коннектором для подключения к PostgreSQL и чтения изменений.

[![create-role-debezium](screenshots/CREATE-ROLE-debezium.png)](screenshots/CREATE-ROLE-debezium.png)

### 6.3. Создание таблиц
Таблица пользователей:

```sql
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

[![create-table-users](screenshots/CREATE-TABLE-users.png)](screenshots/CREATE-TABLE-users.png)

Таблица заказов:

```sql
CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    user_id INT REFERENCES users(id),
    product_name VARCHAR(100),
    quantity INT,
    order_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

[![create-table-orders](screenshots/CREATE-TABLE-orders.png)](screenshots/CREATE-TABLE-orders.png)

Проверка пользователя и таблиц:

```sql
\du
\dt
```

[![roles-check](screenshots/du-check.png)](screenshots/du-check.png)

[![tables-check](screenshots/dt-check.png)](screenshots/dt-check.png)

### 6.4. Выдача прав и создание Publication
Пользователю `debezium` выданы права на подключение к базе, доступ к схеме `public` и чтение нужных таблиц:

```sql
GRANT CONNECT ON DATABASE customers TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON TABLE public.users, public.orders TO debezium;
```

[![grant-privileges](screenshots/GRANT-CONNECT+USAGE+SELECT.png)](screenshots/GRANT-CONNECT+USAGE+SELECT.png)

Создана Publication, содержащая только `users` и `orders`:

```sql
CREATE PUBLICATION dbz_publication
FOR TABLE public.users, public.orders;
```

[![publication](screenshots/PUBLICATION.png)](screenshots/PUBLICATION.png)

Проверить Publication можно командой:

```sql
\dRp+
```

Дополнительная проверка настроек и прав:

[![settings-check](screenshots/settings-check.png)](screenshots/settings-check.png)

### 6.5. Добавление тестовых данных
В таблицу `users` добавлены четыре пользователя:

```sql
INSERT INTO users (name, email) VALUES
('John Doe', 'john@example.com'),
('Jane Smith', 'jane@example.com'),
('Alice Johnson', 'alice@example.com'),
('Bob Brown', 'bob@example.com');
```

[![insert-users](screenshots/INSERT-users.png)](screenshots/INSERT-users.png)

В таблицу `orders` добавлены пять заказов:

```sql
INSERT INTO orders (user_id, product_name, quantity) VALUES
(1, 'Product A', 2),
(1, 'Product B', 1),
(2, 'Product C', 5),
(3, 'Product D', 3),
(4, 'Product E', 4);
```

[![insert-orders](screenshots/INSERT-orders.png)](screenshots/INSERT-orders.png)

Проверка содержимого таблиц:

```sql
SELECT * FROM users;
SELECT * FROM orders;
```

[![users-and-orders-check](screenshots/users+orders-check.png)](screenshots/users+orders-check.png)

## 7. Настройка Debezium Connector
Для подключения к PostgreSQL используется Debezium PostgreSQL Connector. Его настройки находятся в файле `debezium/postgres-connector.json`.

В конфигурации указаны:
- адрес и порт PostgreSQL;
- пользователь и пароль для подключения;
- база данных `customers`;
- префикс Kafka-топиков `customers`;
- плагин логического декодирования `pgoutput`;
- имя replication slot `debezium_slot`;
- Publication `dbz_publication`;
- список отслеживаемых таблиц `public.users` и `public.orders`;
- режим первоначального Snapshot `initial`.

Основные параметры коннектора:

```json
{
  "name": "postgres-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "debezium-pw",
    "database.dbname": "customers",
    "topic.prefix": "customers",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "publication.name": "dbz_publication",
    "publication.autocreate.mode": "disabled",
    "table.include.list": "public.users,public.orders",
    "snapshot.mode": "initial"
  }
}
```

### 7.1. Регистрация коннектора
Конфигурация отправляется в Kafka Connect через REST API. Команда выполняется из корневой папки проекта:

```powershell
curl.exe -X POST `
  -H "Content-Type: application/json" `
  --data-binary "@debezium/postgres-connector.json" `
  http://localhost:8083/connectors
```

[![connector-registration](screenshots/connector-registration.png)](screenshots/connector-registration.png)

### 7.2. Проверка статуса
Проверить состояние коннектора и его задачи:

```powershell
curl.exe http://localhost:8083/connectors/postgres-connector/status
```

В результате коннектор и Task должны иметь состояние `RUNNING`.

[![connector-status](screenshots/connector-status-check.png)](screenshots/connector-status-check.png)

## 8. Проверка передачи изменений в Kafka
После регистрации Debezium выполняет первоначальный Snapshot таблиц `users` и `orders`. Затем продолжает отслеживать изменения через WAL.

### 8.1. Проверка топиков и Snapshot
В Kafka UI (`http://localhost:8085`) проверены два топика:
- `customers.public.users`;
- `customers.public.orders`.

В сообщениях Snapshot значение `op` равно `r`. Поле `before` для первоначальной загрузки имеет значение `null`, а в `after` находятся данные записи.

[![users-snapshot](screenshots/customers.public.users-01.png)](screenshots/customers.public.users-01.png)

[![orders-snapshot](screenshots/customers.public.orders-01.png)](screenshots/customers.public.orders-01.png)

### 8.2. Проверка UPDATE
Для проверки обновления изменено поле `email` у пользователя с `id = 1`:

```sql
UPDATE users
SET email = 'john.updated@example.com'
WHERE id = 1;
```

Debezium обнаружил изменение и отправил событие с `op: u`.

[![users-update](screenshots/users-update.png)](screenshots/users-update.png)

[![users-update-event](screenshots/users-op-u.png)](screenshots/users-op-u.png)

### 8.3. Проверка INSERT
Добавлен новый пользователь:

```sql
INSERT INTO users (name, email)
VALUES ('Alex', 'alex@example.com');
```

В Kafka появилось событие с `op: c`.

[![insert-user](screenshots/INSERT-user-check.png)](screenshots/INSERT-user-check.png)

[![insert-event](screenshots/users-op-c.png)](screenshots/users-op-c.png)

### 8.4. Проверка DELETE
Для проверки удаления удалён заказ с `id = 5`:

```sql
DELETE FROM orders
WHERE id = 5;
```

В Kafka появилось событие с `op: d`. После события удаления Debezium также может отправить Tombstone-сообщение с пустым значением.

[![delete-order](screenshots/DELETE-orders.png)](screenshots/DELETE-orders.png)

[![delete-event](screenshots/orders-op-d.png)](screenshots/orders-op-d.png)

## 9. Python Consumer
Для чтения событий из Kafka используется Python и библиотека `confluent-kafka`.

Установка зависимостей выполняется в виртуальном окружении:

```powershell
cd consumer
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Consumer подписывается на два топика:
- `customers.public.users`;
- `customers.public.orders`.

После получения сообщения программа разбирает JSON и выводит в терминал:
- название топика;
- таблицу-источник;
- тип операции (`SNAPSHOT`, `INSERT`, `UPDATE`, `DELETE`);
- partition и offset;
- значения `before` и `after`.

Для Tombstone-сообщений предусмотрена отдельная проверка, так как их `value` равен `null`.

Запуск Consumer выполняется из папки `consumer` при активном виртуальном окружении:

```powershell
python consumer.py
```

В конфигурации Consumer используются внешние адреса Kafka-брокеров: `127.0.0.1:9094`, `127.0.0.1:9095` и `127.0.0.1:9096`.

Для повторного чтения уже полученных сообщений можно использовать новую `group.id`. При запуске с прежней группой Consumer продолжает чтение с сохранённых offsets.

## 10. Мониторинг Kafka Connect
Для получения метрик Kafka Connect используется JMX Prometheus Exporter. Он подключён к JVM Kafka Connect и предоставляет метрики по HTTP на порту `9876`.

### 10.1. Проверка JMX Exporter
Проверить доступность метрик можно командой:

```powershell
curl.exe http://localhost:9876/metrics
```

В ответе доступны JVM-метрики и метрики Kafka Connect.

[![jvm-metrics](screenshots/jvm-metrics-check.png)](screenshots/jvm-metrics-check.png)

[![kafka-connect-metrics](screenshots/kafka-connect-metrics-check.png)](screenshots/kafka-connect-metrics-check.png)

### 10.2. Настройка и проверка Prometheus
Prometheus собирает метрики с Kafka Connect по адресу `http://kafka-connect:9876/metrics` внутри Docker-сети.

В `prometheus/prometheus.yml` для этого используется отдельная задача `kafka-connect-host`.

Проверить состояние цели сбора метрик можно в интерфейсе Prometheus:

`http://localhost:9090/targets`

Цель `kafka-connect-host` должна иметь состояние `UP`.

[![prometheus-targets](screenshots/prometheus-check.png)](screenshots/prometheus-check.png)

В Prometheus также проверена метрика состояния коннектора:

```promql
kafka_connect_connector_status
```

[![prometheus-connector-status](screenshots/prometheus-connector-status.png)](screenshots/prometheus-connector-status.png)

### 10.3. Grafana
Grafana использует Prometheus в качестве источника данных. Для подключения указан адрес `http://prometheus:9090`.

Dashboard `Kafka Connect Overview` показывает:
- общее количество задач;
- количество запущенных, остановленных и завершившихся с ошибкой задач;
- состояние коннекторов и задач;
- информацию о Connect Worker.

[![grafana-dashboard](screenshots/grafana-check.png)](screenshots/grafana-check.png)

Дополнительно добавлен график `Source Record Write Rate`. Он показывает скорость записи событий Source Task в Kafka. Для расчёта скорости используется запрос PromQL:

```promql
rate(kafka_connect_source_task_source_record_write_total[5m])
```

[![grafana-source-record-write-rate](screenshots/grafana-source-record-write-rate.png)](screenshots/grafana-source-record-write-rate.png)

Итоговый Dashboard:

[![grafana-final-dashboard](screenshots/grafana-final-dashboard.png)](screenshots/grafana-final-dashboard.png)

## 11. Остановка проекта
Для остановки контейнеров выполнить из корневой папки проекта:

```powershell
docker compose down
```

Команда останавливает и удаляет контейнеры и сеть, но сохраняет данные в именованных Docker volumes. Для полного удаления данных вместе с volumes используется `docker compose down -v`. В этом случае данные PostgreSQL и Kafka будут удалены.
