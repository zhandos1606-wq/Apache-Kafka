# Практическая работа 6 - настройка защищённого соединения и управление доступом в Apache Kafka

## 1. Описание проекта

В данной практической работе настроен кластер Apache Kafka из трёх брокеров с использованием SSL. Для проверки доступа используются сертификаты клиентов и ACL.

В рамках работы:
- подготовлены сертификаты для трёх брокеров и клиентов;
- настроены Keystore и Truststore;
- включено SSL-соединение между брокерами и клиентами;
- созданы топики `topic-1` и `topic-2`;
- настроены права доступа для Producer и Consumer;
- проверена отправка и получение сообщений.

Для проверки используется Python и библиотека `confluent-kafka`.

## 2. Используемые технологии

- Confluent Platform 7.4.4 (Apache Kafka 3.4.x)
- ZooKeeper
- Docker Compose
- SSL / mTLS
- OpenSSL
- Python 3.13
- confluent-kafka 2.16.2

## 3. Архитектура проекта

В проекте используются ZooKeeper и три брокера Kafka, запущенные с помощью Docker Compose. Для защиты соединений используется SSL с обязательной проверкой клиентских сертификатов (mTLS).

Общий процесс:
1. ZooKeeper используется для координации брокеров Kafka.
2. Между брокерами настроено внутреннее SSL-соединение.
3. Для внешних подключений используются SSL-порты брокеров.
4. Клиенты Producer и Consumer подключаются с помощью собственных сертификатов.
5. Kafka проверяет права клиентов на основе ACL.
6. Producer отправляет сообщения в `topic-1` и `topic-2`.
7. Consumer может читать сообщения из `topic-1`, но не имеет доступа к чтению `topic-2`.

Внутренние и внешние адреса брокеров:

| Брокер | Внутренний адрес | Порт на локальном компьютере |
|---|---|---:|
| kafka-1 | `kafka-1:19093` | `localhost:9093` |
| kafka-2 | `kafka-2:19093` | `localhost:9094` |
| kafka-3 | `kafka-3:19093` | `localhost:9095` |

## 4. Структура проекта

Назначение основных файлов и папок:

- `docker-compose.yml` - запуск ZooKeeper и трёх брокеров Kafka;
- `configs/` - общие и индивидуальные настройки брокеров, а также конфигурации Admin, Producer и Consumer;
- `certs/ca.crt` и `certs/ca.key` - сертификат и приватный ключ центра сертификации (CA);
- `certs/kafka-1/`, `certs/kafka-2/`, `certs/kafka-3/` - сертификаты, ключи, Keystore и Truststore брокеров;
- `certs/clients/` - сертификаты и Keystore клиентов `admin`, `producer` и `consumer`, а также общий клиентский Truststore;
- `app/producer.py` - Python Producer для отправки сообщений;
- `app/consumer.py` - Python Consumer для чтения сообщений;
- `app/ssl_config.py` - общие SSL-настройки Python-клиентов;
- `app/requirements.txt` - зависимости Python-проекта;
- `scripts/generate-certs.sh` - скрипт генерации сертификатов при необходимости их пересоздания;
- `scripts/init-topics-acl.sh` - создание топиков и настройка ACL;
- `scripts/start.sh` - запуск стенда и проверка доступности брокеров;
- `scripts/verify.py` - скрипт автоматизированной проверки;
- `screenshots/` - скриншоты выполненных этапов.

## 5. Настройка SSL и сертификатов

Для работы SSL в проекте используется отдельный сертификат для каждого брокера и клиента. Сертификаты подписаны общим центром сертификации (CA). Готовые сертификаты и хранилища включены в каталог `certs/`.

Для брокеров подготовлены:
- сертификат и приватный ключ;
- Keystore в формате PKCS12;
- Truststore в формате PKCS12;
- файлы с паролями для доступа к хранилищам.

Для клиентов подготовлены сертификаты `admin`, `producer` и `consumer`. Администратор используется для создания топиков и ACL, Producer - для отправки сообщений, Consumer - для чтения сообщений.

На SSL listener включена обязательная проверка клиентского сертификата. Имена клиентов определяются по Common Name (CN) сертификата и используются в ACL, например `User:CN=producer` и `User:CN=consumer`.

В конфигурации Python-клиентов также задано использование IPv4 для подключения к опубликованным Docker-портам.

## 6. Развёртывание инфраструктуры

Для запуска проекта требуется установленный Docker Desktop с Docker Compose v2. Команды ниже выполняются в Windows PowerShell из корневой папки проекта, где находится `docker-compose.yml`.

### 6.1. Проверка конфигурации и запуск

Проверить конфигурацию Docker Compose:

```powershell
docker compose config
```

Запустить контейнеры:

```powershell
docker compose up -d
```

[![docker-compose](screenshots/docker-compose.png)](screenshots/docker-compose.png)

### 6.2. Проверка состояния контейнеров

Проверить состояние контейнеров:

```powershell
docker compose ps
```

В результате должны отображаться четыре запущенных контейнера: ZooKeeper и три брокера Kafka.

[![docker-compose-ps](screenshots/docker-compose-ps.png)](screenshots/docker-compose-ps.png)

### 6.3. Проверка SSL-подключения к брокерам

Для проверки доступности брокеров через SSL используется команда:

```powershell
docker compose exec kafka-1 kafka-broker-api-versions --bootstrap-server kafka-1:19093 --command-config /etc/kafka/configs/admin.properties
```

В ответе отображаются три брокера: `kafka-1:19093`, `kafka-2:19093` и `kafka-3:19093`.

[![ssl-connection-check](screenshots/SSL-connection-check-kafka.png)](screenshots/SSL-connection-check-kafka.png)

## 7. Создание топиков и настройка ACL

Для создания топиков и назначения прав доступа выполняется скрипт:

```powershell
docker compose exec kafka-1 bash /scripts/init-topics-acl.sh
```

Создаются два топика:
- `topic-1`;
- `topic-2`.

Для каждого топика настроены 3 партиции и replication factor 3. Минимальное количество синхронизированных реплик установлено в 2.

Права доступа настроены следующим образом:

| Клиент | `topic-1` | `topic-2` |
|---|---|---|
| Producer (`CN=producer`) | WRITE | WRITE |
| Consumer (`CN=consumer`) | READ | DENY READ |
| Admin (`CN=admin`) | Администрирование | Администрирование |

Для Consumer также разрешено использование группы `consumer-group`. На брокерах отключено автоматическое разрешение доступа при отсутствии ACL (`allow.everyone.if.no.acl.found=false`). Для `topic-2` установлен явный запрет `DENY READ` для Consumer.

[![topics-and-acl](screenshots/init-topics-acl.png)](screenshots/init-topics-acl.png)

## 8. Настройка и запуск Producer и Consumer

Для Python-клиентов используется библиотека `confluent-kafka`.

### 8.1. Установка зависимостей

Установить зависимости из корневой папки проекта:

```powershell
py -m pip install -r .\app\requirements.txt
```

### 8.2. Проверка отправки сообщений Producer

Запустить Producer:

```powershell
py .\app\producer.py
```

Producer подключается к Kafka с сертификатом `producer` и отправляет по три тестовых сообщения в каждый топик. После отправки ожидаются подтверждения доставки от брокеров.

[![producer](screenshots/producer-py.png)](screenshots/producer-py.png)

### 8.3. Проверка чтения из topic-1

Запустить Consumer для чтения `topic-1`:

```powershell
py .\app\consumer.py topic-1
```

Consumer подключается с сертификатом `consumer` и использует группу `consumer-group`. В результате выводятся полученные сообщения. Для остановки программы используется `Ctrl+C`.

[![consumer-topic-1](screenshots/consumer-py_topic1.png)](screenshots/consumer-py_topic1.png)

### 8.4. Проверка запрета чтения из topic-2

Запустить Consumer для чтения `topic-2`:

```powershell
py .\app\consumer.py topic-2
```

Поскольку для `CN=consumer` настроен запрет `READ`, чтение сообщений не выполняется. В терминале отображается сообщение:

```text
Нет прав на чтение: topic-2
```

[![consumer-topic-2](screenshots/consumer-py_topic2.png)](screenshots/consumer-py_topic2.png)

Если необходимо повторно прочитать сообщения из `topic-1`, можно сбросить offset группы на начало топика:

```powershell
docker compose exec kafka-1 kafka-consumer-groups --bootstrap-server kafka-1:19093 --command-config /etc/kafka/configs/admin.properties --group consumer-group --topic topic-1 --reset-offsets --to-earliest --execute
```

## 9. Результаты работы

В ходе запуска и проверки стенда получены следующие результаты:

- ZooKeeper и все три брокера Kafka успешно запущены;
- SSL-подключение к кластеру проверено, все три брокера отвечают на запрос API versions;
- созданы топики `topic-1` и `topic-2` с тремя партициями и тремя репликами;
- Producer успешно отправляет сообщения в оба топика;
- Consumer успешно читает сообщения из `topic-1`;
- при попытке чтения `topic-2` Consumer получает отказ в доступе.

Таким образом, защищённое соединение и разграничение доступа с помощью ACL работают согласно заданию.

## 10. Остановка проекта

Для остановки и удаления контейнеров выполнить из корневой папки проекта:

```powershell
docker compose down
```

## 11. Примечание по безопасности

Сертификаты, приватные ключи и пароли в данном проекте предназначены только для учебного стенда. Их нельзя использовать в production или для защиты реальных данных. При публикации проекта в открытом репозитории не следует размещать приватный ключ CA и закрытые ключи клиентов и брокеров.
