# Практическая работа № 7 — Apache Kafka и интеграция с Hadoop HDFS

## 1. Описание проекта

В практической работе подготовлен и проверен локальный кластер Apache Kafka из трёх брокеров в режиме KRaft. Настроены репликация и хранение сообщений, подключён Confluent Schema Registry и выполнена интеграция Kafka с Apache Hadoop HDFS.

В ходе локальной проверки:

- создан топик `orders` с тремя партициями и коэффициентом репликации 3;
- настроены политика очистки логов, срок хранения сообщений, размер сегмента и минимальное число синхронных реплик;
- зарегистрирована JSON Schema `OrderEvent` в Schema Registry под subject `orders-value`;
- Python Producer отправил шесть тестовых сообщений;
- Python Consumer прочитал шесть сообщений и проверил их по JSON Schema;
- штатный `kafka-console-consumer.sh` прочитал те же шесть сообщений;
- отдельный HDFS Sink прочитал сообщения из Kafka и сохранил их в HDFS через WebHDFS;
- проверены список файлов и содержимое записей в HDFS, состояние NameNode и DataNode, а также целостность файловой системы.

> **Среда выполнения и границы результата.** Фактически проверенный стенд запускался локально на Windows с Docker Desktop (Docker VMM) и Ubuntu в WSL2. При работе с Yandex Cloud возникли проблемы с подключением из локального окружения. Также не удалось получить промокод на стартовый грант для использования облачных ресурсов. Поэтому для выполнения и проверки практической работы был развёрнут локальный стенд на Docker Compose. Кластер Yandex Managed Service for Apache Kafka в рамках этой работы не создавался. Конфигурация Terraform для создания облачных ресурсов подготовлена отдельно, но terraform apply не выполнялся. Приведённые ниже скриншоты и логи подтверждают локальное выполнение Kafka, Schema Registry и Hadoop, но не подтверждают развёртывание в Yandex Cloud.

## 2. Используемые технологии

| Компонент | Версия / конфигурация |
|---|---|
| Apache Kafka | 3.9.1, KRaft |
| Confluent Schema Registry | 7.7.1 |
| Apache Hadoop | 3.4.1, HDFS |
| Python в контейнере приложения | `python:3.12-slim` |
| `confluent-kafka` | 2.6.1 |
| `requests` | 2.32.3 |
| `jsonschema` | 4.23.0 |
| Docker Desktop | 29.10.1 |
| Docker Compose | 5.8.1 |
| WSL | Ubuntu, WSL2 |

## 3. Архитектура проекта

Все компоненты локального стенда запускаются через Docker Compose и взаимодействуют по внутренней Docker-сети. Для локального подключения Kafka используется `PLAINTEXT`. Это учебная конфигурация для изолированной Docker-сети, а не защищённая облачная схема подключения.

```text
                         Docker Compose network

  Python Producer                         Confluent Schema Registry
        |                                            |
        | JSON                                       | schema lookup
        v                                            v
  +--------------------- Kafka cluster ---------------------+
  |                         KRaft                            |
  |  kafka-1:9092       kafka-2:9092       kafka-3:9092       |
  |                                                           |
  |                  topic: orders                            |
  +-----------------------------+-----------------------------+
                                |
                 +--------------+--------------+
                 |                             |
                 v                             v
          Python Consumer                Python HDFS Sink
          (JSON Schema validation)       (WebHDFS)
                                                |
                                                v
                                         Hadoop HDFS
                                         NameNode :9870
                                         DataNode
                                         /events/orders/
                                           <partition>/
                                             <offset>.json
```

Основной поток данных: Producer отправляет JSON-сообщения в `orders`; Python Consumer читает сообщения и проверяет их структуру по зарегистрированной JSON Schema; HDFS Sink независимо читает сообщения и сохраняет каждую запись в отдельный JSON-файл в HDFS. HDFS Sink подтверждает Kafka offset только после успешной записи файла.

## 4. Структура проекта

Основные каталоги и файлы:

- `docker-compose.yml` — Schema Registry, NameNode, DataNode и сервисы инструментов;
- `compose.local.yml` — три локальных брокера Kafka в режиме KRaft;
- `config/client-local.env` — адреса брокеров и локальный протокол `PLAINTEXT`;
- `config/registry-local.env` — настройки Schema Registry и служебного топика;
- `app/producer.py` — Python Producer;
- `app/consumer.py` — Python Consumer;
- `app/hdfs_sink.py` — Kafka Consumer с записью в HDFS через WebHDFS;
- `app/common.py` — общая конфигурация Kafka, чтение схемы и валидация сообщений;
- `app/register.py` — регистрация JSON Schema в Schema Registry;
- `app/requirements.txt` — зависимости Python;
- `schemas/order.json` — схема события заказа;
- `hadoop/core-site.xml`, `hadoop/hdfs-site.xml` — настройки HDFS;
- `scripts/` — скрипты проверки, запуска и вспомогательные инструменты;
- `docs/REVIEWER.md` — инструкции по запуску и ручной проверке;
- `terraform/` — пример планируемой облачной конфигурации Yandex Cloud;
- `examples/` — примеры сообщений и ожидаемых результатов;
- `screenshots/` — скриншоты фактически выполненных этапов;
- `evidence/local/` — текстовые логи и результаты локальной проверки.

## 5. Локальные ресурсы

Характеристики компьютера и лимиты Docker Desktop, использованные при запуске:

| Ресурс | Значение |
|---|---:|
| Оперативная память компьютера | 15,9 ГБ |
| CPU limit Docker VM | 4 vCPU |
| Memory limit Docker VM | 6 ГиБ |
| Swap Docker VM | 2048 МиБ |
| Память, видимая Docker Engine во время проверки | 6 254 546 944 байт (около 5,82 ГиБ) |
| Kafka JVM heap на брокер | `-Xms256m -Xmx512m` |

Это суммарные ресурсы локальной Docker VM, а не отдельная аппаратная конфигурация каждого брокера. Все три брокера работают на одном компьютере. Для данных брокеров Docker Compose использует отдельный именованный volume на каждый брокер; физически эти volumes размещаются на хранилище Docker Desktop и не являются тремя независимыми дисками.

### 5.1. Планируемые ресурсы Terraform для Yandex Cloud (не развёрнуты)

В Terraform-плане были описаны следующие ресурсы. Они не создавались через `terraform apply` и приведены только как проектная конфигурация:

| Ресурс | CPU | RAM | Диски |
|---|---:|---:|---|
| Каждый Kafka-брокер (3 шт.) | 2 vCPU | 8 ГБ | 1 network-SSD, 32 ГБ |
| Integration VM | 4 vCPU | 8 ГБ | 1 network-SSD, 40 ГБ |

В подготовленной конфигурации три брокера планировались в зоне `kz1-a`. Это описание Terraform-плана, а не подтверждение фактического создания ресурсов в Yandex Cloud.

## 6. Конфигурация Kafka и топики

### 6.1. Кластер

- Три узла: `kafka-1`, `kafka-2`, `kafka-3`.
- Режим метаданных: KRaft, без ZooKeeper.
- Каждый узел выполняет роли `broker,controller`.
- Controller quorum состоит из трёх голосующих узлов.
- Внутренний listener: `PLAINTEXT`, порт `9092`; controller listener — `9093`.
- `auto.create.topics.enable=false`.
- `min.insync.replicas=2`.
- `default.replication.factor=3`.

Проверка состояния трёх брокеров и KRaft quorum:

```bash
docker compose -f docker-compose.yml -f compose.local.yml ps kafka-1 kafka-2 kafka-3

docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \\
  /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 describe --status
```

**Скриншот 01 — три брокера и KRaft quorum:**

![Скриншот 01 — три брокера Kafka и KRaft quorum](screenshots/kafka-brokers.png)

### 6.2. Топики

| Топик | Партиции | Replication factor | Параметры |
|---|---:|---:|---|
| `orders` | 3 | 3 | `cleanup.policy=delete`; `retention.ms=86400000` (24 часа); `segment.bytes=134217728` (128 МиБ); `min.insync.replicas=2` |
| `orders-schemas` | 1 | 3 | `cleanup.policy=compact`; `min.insync.replicas=2` |

Для топика `orders` в выводе `kafka-topics.sh --describe` у каждой партиции указаны три реплики, а `ISR` включает все три брокера.

В конфигурации топика Kafka CLI показывает `cleanup.policy`, `retention.ms` и `segment.bytes`. Это topic-level имена соответствующих настроек; на уровне конфигурации брокера им соответствуют `log.cleanup.policy`, `log.retention.ms` и `log.segment.bytes`.

Для повторной проверки конфигурации из корня проекта в Ubuntu/WSL2:

```bash
docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders

docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka-1:9092 \
  --entity-type topics --entity-name orders --describe
```

**Скриншот 02 — три партиции, коэффициент репликации 3 и ISR:**

![Скриншот 02 — описание топика и репликация](screenshots/topic-replication.png)

## 7. Schema Registry и схема данных

Schema Registry работает в контейнере `schema-registry` на версии 7.7.1. Внутри Docker-сети приложение обращается к нему по адресу `http://schema-registry:8081`; в Windows опубликован локальный адрес `http://127.0.0.1:8081`.

Зарегистрированный subject: `orders-value`. Тип схемы — `JSON`, формат — JSON Schema Draft-07. Схема `schemas/order.json` описывает объект `OrderEvent`:

| Поле | Тип | Ограничение |
|---|---|---|
| `id` | string | обязательное |
| `product` | string | обязательное |
| `quantity` | integer | обязательное, минимум 1 |

Регистрация из контейнера приложения:

```bash
docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app python app/register.py
```

Проверка REST API из Windows PowerShell:

```powershell
curl.exe -i http://127.0.0.1:8081/subjects
curl.exe -i -X GET http://127.0.0.1:8081/subjects/orders-value/versions
```

Фактические ответы: `HTTP 200`, subject `orders-value`, версия `[1]`.

**Скриншот 03 — регистрация схемы и ответы REST API:**

![Скриншот 03 — Schema Registry REST API](screenshots/schema-registry.png)

> В этой конфигурации REST API проверялся из Windows PowerShell через опубликованный адрес `127.0.0.1:8081`. Из Ubuntu WSL2 запрос к `localhost:8081` не проходил при использовании Docker VMM. Из контейнеров Docker Registry доступен по адресу `http://schema-registry:8081`.

> Приложение отправляет в Kafka обычный JSON. `common.py` получает зарегистрированную схему из Schema Registry и использует `jsonschema` для проверки данных. Это не Confluent Avro/Protobuf wire-format serialization.

## 8. Producer и Consumer

Producer (`app/producer.py`) создаёт шесть тестовых заказов с идентификаторами `demo-0` … `demo-5`, значением `product=book` и `quantity` от 1 до 6. Записи распределяются по партициям циклически: по две записи в каждую партицию. Для отправки включены `acks=all` и `enable.idempotence=true`.

Python Consumer (`app/consumer.py`) использует отдельную consumer group, читает шесть сообщений и проверяет их через зарегистрированную JSON Schema. В логах проверенного запуска присутствуют шесть строк `READ` с partition, offset и содержимым сообщения.

Команды выполняются из корня проекта в Ubuntu/WSL2.

Сначала собирается образ Python-приложения:

```bash
docker compose -f docker-compose.yml -f compose.local.yml build app
```

Связь приложения со Schema Registry проверяется из контейнера:

```bash
docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app \\
  python -c "import requests; r=requests.get('http://schema-registry:8081/subjects', timeout=15); print('HTTP:', r.status_code); print('Subjects:', r.text); r.raise_for_status()"
```

**Скриншот 04 — сборка приложения и проверка связи с Schema Registry:**

![Скриншот 04 — сборка приложения и подключение к Registry](screenshots/app-build.png)

### 8.1. Проверка отправки сообщений Producer

Producer (`app/producer.py`) создаёт шесть тестовых заказов с идентификаторами `demo-0` … `demo-5`, значением `product=book` и `quantity` от 1 до 6. Записи распределяются по партициям циклически: по две записи в каждую партицию. Для отправки включены `acks=all` и `enable.idempotence=true`.

```bash
export RUN_ID=demo
set -o pipefail

docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app \\
  python app/producer.py 2>&1 | tee evidence/local/producer.txt
```

В проверенном запуске Producer отправил шесть сообщений; все шесть получили подтверждение `DELIVERED`.

**Скриншот 05 — успешная отправка сообщений Producer:**

![Скриншот 05 — логи Producer](screenshots/producer.png)

### 8.2. Проверка чтения сообщений Python Consumer

Python Consumer (`app/consumer.py`) использует отдельную consumer group, читает шесть сообщений и проверяет их через зарегистрированную JSON Schema. В логах проверенного запуска присутствуют шесть строк `READ` с partition, offset и содержимым сообщения.

```bash
docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app \\
  python app/consumer.py 2>&1 | tee evidence/local/consumer.txt
```

**Скриншот 06 — успешное чтение сообщений Python Consumer:**

![Скриншот 06 — логи Python Consumer](screenshots/consumer.png)

### 8.3. Проверка штатным Kafka Console Consumer

Для отдельной проверки чтения сообщений используется штатный `kafka-console-consumer.sh` из образа Apache Kafka:

```bash
docker compose -f docker-compose.yml -f compose.local.yml run --rm -T cli \\
  '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic orders --group "practicum7-console-${RUN_ID}" --consumer-property auto.offset.reset=earliest --max-messages 6 --timeout-ms 60000 --property print.partition=true --property print.offset=true' \\
  2>&1 | tee evidence/local/console-consumer.txt
```

В проверенном запуске Console Consumer вывел шесть JSON-сообщений из трёх партиций и завершился сообщением `Processed a total of 6 messages`.

**Скриншот 07 — чтение сообщений штатным Kafka CLI:**

![Скриншот 07 — kafka-console-consumer.sh](screenshots/kafka-console-consumer.png)

Для повторного прогона используйте новый `RUN_ID`. Consumer с новой группой и `auto.offset.reset=earliest` прочитает доступные записи с начала топика. Чтобы сравнивать только записи нового запуска, передавайте приложению корректные `START_OFFSETS` для трёх партиций.

## 9. Интеграция Kafka с Hadoop HDFS

Для второго задания выбран Apache Hadoop HDFS. В локальном стенде работают:

- NameNode (`namenode`), Web UI на `http://localhost:9870`;
- один DataNode (`datanode`);
- WebHDFS на порту 9870;
- `dfs.replication=1`.

HDFS Sink (`app/hdfs_sink.py`) читает сообщения из топика `orders`, валидирует их по JSON Schema, создаёт каталоги и записывает JSON-файлы по пути:

```text
/events/orders/<partition>/<offset>.json
```

После успешной записи файла Sink синхронно подтверждает соответствующий Kafka offset. В проверенном прогоне записано шесть файлов — по два в каталогах партиций `0`, `1` и `2`.

Запуск Sink:

```bash
export RUN_ID="hdfs-$(date +%s)"
set -o pipefail

docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app \
  python app/hdfs_sink.py 2>&1 | tee evidence/local/hdfs-sink.txt
```

В проверенном запуске Sink сохранил шесть сообщений в отдельные JSON-файлы и подтвердил Kafka offsets после успешной записи.

**Скриншот 08 — логи передачи сообщений из Kafka в HDFS:**

![Скриншот 08 — успешная работа HDFS Sink](screenshots/hadoop-hdfs-sink.png)

Проверка состояния HDFS, списка файлов и содержимого записей:

```bash
docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode hdfs dfsadmin -report

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode hdfs dfsadmin -safemode get

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \\
  hdfs dfs -ls -R /events/orders

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \\
  hdfs dfs -cat '/events/orders/*/*.json'
```

**Скриншот 09 — список файлов и содержимое записей в HDFS:**

![Скриншот 09 — файлы и JSON-данные в HDFS](screenshots/hadoop-hdfs-data.png)

**Скриншот 10 — веб-интерфейс NameNode:**

![Скриншот 10 — Hadoop NameNode Web UI](screenshots/hadoop-namenode-ui.png)

Проверка целостности файловой системы:

```bash
docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \\
  hdfs fsck /events/orders -files -blocks -locations
```

**Скриншот 11 — результат проверки HDFS FSCK:**

![Скриншот 11 — HDFS FSCK HEALTHY](screenshots/hdfs-fsck.png)

Фактическая проверка показала один Live DataNode, `Safe mode is OFF`, шесть JSON-файлов и результат HDFS FSCK `HEALTHY`. Для локального одноузлового HDFS значение репликации равно 1; это демонстрационный стенд, а не отказоустойчивая конфигурация.

## 10. Запуск локального стенда с нуля

Требуются Windows с WSL2/Ubuntu, Docker Desktop с Docker VMM или WSL2 backend, Docker Compose, Bash, Python 3, `curl` и интернет для получения образов. Для использованного компьютера Docker VM была настроена на 4 CPU, 6 ГиБ RAM и 2 ГиБ swap.

Откройте Ubuntu (WSL2), перейдите в корень проекта и проверьте Compose-конфигурацию:

```bash
cd "/mnt/c/Users/<WindowsUser>/Desktop/Apache Kafka/Практическая работа №7"
docker compose -f docker-compose.yml -f compose.local.yml config --quiet
```

Запустите Kafka:

```bash
docker compose -f docker-compose.yml -f compose.local.yml up -d kafka-1 kafka-2 kafka-3
```

Создайте топики:

```bash
docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --create --if-not-exists --topic orders --partitions 3 --replication-factor 3 \
  --config cleanup.policy=delete --config min.insync.replicas=2 \
  --config retention.ms=86400000 --config segment.bytes=134217728

docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 \
  --create --if-not-exists --topic orders-schemas --partitions 1 --replication-factor 3 \
  --config cleanup.policy=compact --config min.insync.replicas=2
```

Запустите остальные сервисы:

```bash
docker compose -f docker-compose.yml -f compose.local.yml up -d schema-registry namenode datanode
```

Соберите приложение и зарегистрируйте схему:

```bash
docker compose -f docker-compose.yml -f compose.local.yml build app

docker compose -f docker-compose.yml -f compose.local.yml run --rm -T app \
  python app/register.py
```

Затем выполните команды разделов 8 и 9 и проверьте общий статус:

```bash
docker compose -f docker-compose.yml -f compose.local.yml ps
```

**Скриншот 12 — итоговый список запущенных сервисов:**

![Скриншот 12 — все сервисы Compose находятся в состоянии Up](screenshots/services-running.png)

**Примечание по Docker VMM.** В этой среде порт Schema Registry `8081` проверялся из Windows PowerShell через `curl.exe http://127.0.0.1:8081/subjects`. Из Ubuntu WSL2 запрос к `localhost:8081` не проходил, хотя контейнер Registry был запущен. Для запросов из контейнеров используйте `http://schema-registry:8081`, а для REST-проверок на Windows — `http://127.0.0.1:8081`.

## 11. Результаты и подтверждающие материалы

### Скриншоты

Скриншоты размещены непосредственно после описания соответствующего этапа в разделах 6–10 и идут в хронологическом порядке выполнения: запуск Kafka и проверка KRaft quorum, настройка топика, Schema Registry, сборка приложения, Producer, Python Consumer, Console Consumer, HDFS Sink, проверка данных HDFS, NameNode Web UI, HDFS FSCK и итоговый статус сервисов.

### Текстовые логи

Основные текстовые результаты находятся в `evidence/local/`.

- `01-kafka-brokers.txt` и `quorum.txt` — состояние брокеров и KRaft quorum;
- `topic-replication.txt` — описание топика и параметры хранения;
- `schema-registry.txt` — список subjects и версии схем;
- `producer.txt` — подтверждения отправки сообщений;
- `consumer.txt` — подтверждения чтения сообщений Python Consumer;
- `console-consumer.txt` — чтение шести сообщений штатным `kafka-console-consumer.sh`;
- `hdfs-sink.txt`, `hdfs-files.txt`, `hdfs-data.jsonl` — запись и чтение файлов HDFS;
- `hdfs-report.txt`, `hdfs-fsck.txt` — состояние DataNode и проверка целостности;
- `services.txt` — состояние сервисов Compose;
- `verification-summary.txt` и `result.txt` — сводка проверки сохранённых результатов.

Сохранённые доказательства можно повторно сверить без запуска контейнеров:

```bash
python3 scripts/check-results.py evidence/local demo
```

Команда сверяет сохранённые логи и формирует `evidence/local/result.txt`; она не запускает Kafka или Hadoop.

## 12. Ограничения локальной реализации

1. Kafka запущена локально в Docker Compose, а не как Yandex Managed Service for Apache Kafka в Yandex Cloud.
2. Локальные соединения Kafka используют PLAINTEXT внутри Docker-сети. Параметры защищённого подключения к облачному кластеру (SASL_SSL/SCRAM-SHA-512) подготовлены отдельно, но в рамках данного запуска не применялись.
3. Hadoop представлен одним NameNode и одним DataNode; `dfs.replication=1`. Это демонстрация интеграции, а не отказоустойчивая production-конфигурация HDFS.
4. Все три брокера работают на одном физическом компьютере. KRaft quorum и RF=3 проверены, но это не эквивалентно распределению брокеров по независимым серверам или зонам доступности.
5. Облачное развёртывание в Yandex Cloud в рамках этого запуска не выполнялось. Локальный вариант демонстрирует конфигурацию и репликацию Kafka, работу Schema Registry, Producer/Consumer и интеграцию с выбранной внешней системой Hadoop HDFS.

## 13. Остановка стенда

Остановить контейнеры, сохранив named volumes и данные:

```bash
docker compose -f docker-compose.yml -f compose.local.yml down
```

Если требуется полностью удалить стенд вместе с данными Kafka и HDFS:

```bash
docker compose -f docker-compose.yml -f compose.local.yml down -v
```

Команда `down -v` удаляет именованные тома и сохранённые данные. Выполняйте её только после сохранения логов и скриншотов.
