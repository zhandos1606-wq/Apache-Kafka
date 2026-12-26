# Финальный проект — «Покупай выгодно» на Apache Kafka

## 1. Описание проекта

В рамках финального проекта реализован учебный стенд аналитической платформы интернет-магазина. Магазин загружает каталог товаров в Apache Kafka, потоковый обработчик проверяет товары по списку запретов, а разрешённые товары сохраняются в каталоге. Клиенты могут искать товары, отправлять события взаимодействия и получать персональные рекомендации.

Для отказоустойчивости используются два Kafka-кластера. Данные из основного кластера реплицируются во второй, затем попадают в HDFS и обрабатываются Apache Spark. Доступ к Kafka защищён TLS, клиентской аутентификацией по сертификатам и ACL. Мониторинг реализован с помощью Prometheus, Grafana и Alertmanager.

## 2. Используемые технологии

| Технология | Назначение |
|---|---|
| Apache Kafka 3.9.1 | Передача и хранение потоковых данных |
| Kafka KRaft | Управление метаданными кластера без ZooKeeper |
| Kafka Streams | Потоковая фильтрация запрещённых товаров |
| MirrorMaker 2 | Репликация данных из основного кластера во второй |
| Kafka Connect | Запись событий каталога в файл для проверки |
| Python 3.11, confluent-kafka 2.8.2 | SHOP/CLIENT CLI, outbox и сервисы интеграции |
| Java 17 | Реализация Kafka Streams |
| PostgreSQL 16.8 | Каталог товаров, запросы клиентов и рекомендации |
| Apache Hadoop HDFS 3.4.1 | Хранение данных для аналитики |
| Apache Spark 3.5.5 | Пакетная обработка событий и расчёт рекомендаций |
| JMX Exporter 1.0.1 | Экспорт метрик Kafka-брокеров |
| Prometheus 3.2.1 | Сбор и оценка метрик, вычисление alert rules |
| Grafana 11.6.0 | Визуализация метрик |
| Alertmanager 0.28.1 | Маршрутизация уведомлений о сбоях |
| Docker Compose | Запуск локального стенда |

## 3. Архитектура проекта

В проекте работают два Kafka-кластера — `primary` и `secondary`, по три брокера в каждом. Брокеры работают в совмещённом режиме `broker,controller` на базе KRaft. ZooKeeper не используется.

Общий поток данных:

```text
SHOP API
   |
   v
Kafka primary: products.raw -----> Kafka Streams <----- products.banned
                                       |
                         +-------------+-------------+
                         |                           |
                         v                           v
                products.filtered             products.invalid
                         |
             +-----------+------------+
             |           |            |
             v           v            v
         PostgreSQL  Kafka Connect  MirrorMaker 2
         (каталог)    (файл-журнал)      |
                                       v
                                 Kafka secondary
                                       |
                            +----------+----------+
                            |                     |
                            v                     v
                           HDFS                Spark
                                                  |
                                                  v
                                         recommendations topic
                                                  |
                                                  v
                                             PostgreSQL

CLIENT API ---> PostgreSQL (requests + outbox)
                         |
                         v
                 Kafka primary: client.events
                         |
                         +-----> MirrorMaker 2 ---> Kafka secondary ---> HDFS

При позднем запрете товара Kafka Streams отправляет tombstone в products.filtered.
```

Основные этапы обработки:

1. SHOP API читает товары из `data/products.jsonl` и отправляет их в `products.raw`.
2. Kafka Streams сопоставляет товары со списком запретов из `products.banned`. Разрешённые товары публикуются в `products.filtered`, некорректные — в `products.invalid`.
3. При позднем запрете уже опубликованного товара Kafka Streams отправляет tombstone, и товар удаляется из актуального каталога. После снятия запрета товар может вернуться в каталог.
4. Сервис каталога сохраняет актуальное состояние товаров в PostgreSQL. Kafka Connect дополнительно записывает журнал событий каталога в файл.
5. CLIENT API сохраняет запросы и события в PostgreSQL. Отдельный outbox-процесс передаёт события в `client.events`.
6. MirrorMaker 2 копирует разрешённый каталог и события клиентов из `primary` во `secondary` с префиксом `primary.`.
7. HDFS sink сохраняет данные из второго кластера в HDFS. Spark рассчитывает интерес пользователей к категориям и публикует результаты в `recommendations`.
8. Сервис чтения рекомендаций обновляет PostgreSQL, откуда CLIENT API возвращает результаты пользователю.

## 4. Структура проекта

| Файл или каталог | Назначение |
|---|---|
| `compose.yaml` | Описание сервисов, кластеров, сетей и Docker volumes |
| `scripts/start.sh` | Генерация сертификатов, сборка и запуск стенда, bootstrap Kafka |
| `scripts/configure.py` | Генерация конфигураций, сертификатов и настроек инфраструктуры |
| `scripts/demo.sh` | Демонстрационный сценарий: товары, запрет, события и рекомендации |
| `scripts/verify.sh` | Интеграционные проверки проекта |
| `scripts/stop.sh` | Остановка и удаление контейнеров без удаления volumes |
| `services/` | SHOP/CLIENT CLI, outbox, обработчики PostgreSQL, HDFS sink, проверки и webhook receiver |
| `filter/` | Приложение Kafka Streams для фильтрации товаров |
| `analytics/` | Spark job и алгоритм расчёта рекомендаций |
| `infra/monitoring/` | Конфигурации Prometheus, Alertmanager и JMX Exporter |
| `infra/grafana/` | Datasource, dashboard и provisioning Grafana |
| `infra/hadoop/` | Конфигурация HDFS |
| `db/init.sql` | Создание таблиц PostgreSQL |
| `data/` | Тестовые товары, события и список запретов |
| `schemas/product.json` | Контракт данных товара |
| `examples/` | Пример прохождения сценария и таблица соответствия критериям |
| `docs/implementation.md` | Подробное описание реализации и принятых технических решений |
| `evidence/` | Логи и результаты проверок, создаваемые при запуске |
| `screenshots/` | Скриншоты выполненных этапов проекта |

## 5. Настройка TLS и управление доступом (ACL)

Для защиты Kafka используется TLS с проверкой сертификатов клиентов (mTLS). Для брокеров и сервисов подготовлены отдельные сертификаты, подписанные локальным центром сертификации. Имена пользователей определяются по Common Name (CN) сертификата и используются при проверке ACL.

В настройках Kafka:

- включена обязательная проверка клиентского сертификата;
- проверяется имя сервера в сертификате;
- отключено автоматическое разрешение доступа при отсутствии ACL (`allow.everyone.if.no.acl.found=false`);
- административные права оставлены только администратору и необходимым системным пользователям;
- каждому сервису выданы права только на нужные ему топики и группы.

Примеры разграничения доступа:

| Сервис / роль | Разрешённые операции |
|---|---|
| SHOP | Запись товаров в `products.raw` |
| Moderator | Управление запретами через `products.banned` |
| CLIENT outbox | Публикация событий в `client.events` |
| Kafka Streams filter | Чтение исходных товаров и запретов, запись `products.filtered` и `products.invalid` |
| Catalog / Rec-reader | Чтение соответствующих топиков и обновление PostgreSQL |
| MirrorMaker 2 | Чтение исходных данных, запись зеркальных и служебных топиков |

Проверка TLS и ACL выполнялась с использованием сервисных сертификатов, в том числе проверялся отказ в доступе при попытке выполнить неразрешённую операцию.

<details>
<summary>Скриншот — проверка TLS и ACL</summary>

![Проверка TLS и ACL на всех шести брокерах](screenshots/tls-acl-validation-final.png)
</details>

## 6. Развёртывание инфраструктуры

### 6.1. Требования и подготовка

Для запуска необходимы:

- Docker Engine или Docker Desktop;
- Docker Compose v2;
- Git;
- Bash;
- для Windows — Docker Desktop с WSL2 и доступная среда Bash.

Для комфортного запуска полного стенда рекомендуется выделить Docker 16 ГБ RAM, 6 CPU и 25 ГБ свободного диска. Это рекомендуемая конфигурация, а не жёсткая проверка минимальных требований. При первом запуске Docker скачивает образы и собирает несколько приложений, поэтому требуется доступ к Docker Hub, Maven Central и PyPI.

Команды запуска выполняются из корневого каталога проекта.

### 6.2. Запуск стенда

Клонировать репозиторий и перейти в каталог проекта:

```bash
git clone https://github.com/SVFr13nD/final_practicum.git
cd final_practicum
```

Запустить подготовку и инфраструктуру:

```bash
bash scripts/start.sh
```

Скрипт генерирует локальные сертификаты и конфигурации, собирает необходимые образы, запускает оба Kafka-кластера, PostgreSQL, HDFS и мониторинг, создаёт топики и ACL, затем запускает фоновые обработчики. В конце выводится сообщение `Ready`.

Проверить состояние контейнеров:

```bash
docker compose ps
```

На стенде должны быть запущены три брокера `primary`, три брокера `secondary` и остальные сервисы инфраструктуры.

<details>
<summary>Скриншоты — запущенные контейнеры и ресурсы</summary>

![Контейнеры основного кластера](screenshots/docker-ps-primary.png)

![Контейнеры двух Kafka-кластеров](screenshots/docker-ps-primary%2Bsecondary.png)

![Состояние контейнеров и использование ресурсов](screenshots/docker-ps%2Bstats.png)
</details>

### 6.3. Проверка KRaft quorum

Оба Kafka-кластера состоят из трёх узлов. Каждый узел совмещает роли брокера и контроллера. Большинство контроллеров обеспечивает работу quorum при отказе одного узла.

<details>
<summary>Скриншоты — quorum двух кластеров</summary>

![KRaft quorum основного кластера](screenshots/kafka-kraft-quorum.png)

![KRaft quorum второго кластера](screenshots/secondary-kafka-quorum.png)
</details>

### 6.4. Инициализация Kafka

После запуска выполняется bootstrap: создаются прикладные топики, системные настройки и ACL. В проекте автоматическое создание неизвестных топиков отключено, поэтому необходимые топики создаются заранее.

![Результат bootstrap Kafka](screenshots/kafka-bootstrap.png)

## 7. Топики, репликация и фильтрация товаров

### 7.1. Основные топики

| Кластер | Топик | Назначение |
|---|---|---|
| `primary` | `products.raw` | Исходные товары от SHOP API |
| `primary` | `products.banned` | Состояние запрета товара |
| `primary` | `products.filtered` | Актуальные разрешённые товары |
| `primary` | `products.invalid` | Некорректные сообщения |
| `primary` | `client.events` | Поисковые запросы и действия клиентов |
| `secondary` | `primary.products.filtered` | Реплика разрешённого каталога |
| `secondary` | `primary.client.events` | Реплика событий клиентов |
| `secondary` | `recommendations` | Рассчитанные рекомендации пользователей |

Для основных прикладных топиков заданы три партиции, replication factor 3 и `min.insync.replicas=2`. Прикладные Python-продюсеры используют `acks=all` и идемпотентность; Kafka Streams работает с гарантией `exactly_once_v2`. Такая конфигурация позволяет продолжать запись при отказе одного брокера, пока остаётся необходимое число синхронизированных реплик.

<details>
<summary>Скриншоты — топики и репликация в primary и secondary</summary>

![Топики и репликация primary](screenshots/primary-topics-replication.png)

![Топики и репликация secondary](screenshots/secondary-topics-replication.png)

![Проверка параметров топологии Kafka](screenshots/topology-validation.png)

![Проверка replication factor и min ISR](screenshots/kafka-topology-validation.png)
</details>

### 7.2. MirrorMaker 2

MirrorMaker 2 настроен для копирования разрешённого каталога и событий клиентов из `primary` во `secondary`. Для прикладных топиков используется префикс `primary.`. Запрещённые исходные товары не передаются как разрешённый каталог.

![Проверка репликации MirrorMaker 2](screenshots/mirrormaker-replication.png)

### 7.3. Kafka Streams — фильтрация запрещённых товаров

Kafka Streams использует состояние товаров и список запретов. При добавлении запрета товар не попадает в разрешённый каталог. Если товар был запрещён после публикации, обработчик удаляет его из текущего состояния каталога с помощью tombstone. После снятия запрета товар может быть восстановлен.

Сценарий запрета проверен на товаре `p006`:

```bash
# Добавить товар в список запрещённых
docker compose run --rm moderator services.cli ban add p006

# Посмотреть текущие запреты
docker compose run --rm moderator services.cli bans
```

![Проверка запрета товара p006](screenshots/banned-product-check.png)

## 8. Работа SHOP API и CLIENT API

### 8.1. Загрузка каталога через SHOP API

SHOP API читает записи из `data/products.jsonl` и отправляет их в Kafka topic `products.raw`.

```bash
docker compose run --rm shop
```

В результате сообщения получают подтверждения доставки от Kafka с указанием топика, партиции и offset.

![Загрузка товаров через SHOP API](screenshots/shop-api.png)

### 8.2. Поиск товаров и события клиентов

CLIENT API позволяет искать товары в каталоге и отправлять события взаимодействия. Поддерживаются события `view`, `cart`, `purchase` и `review`.

Поиск товаров:

```bash
docker compose run --rm client services.cli search 'часы' --user alice
```

Отправка события:

```bash
docker compose run --rm client services.cli event cart p001 --user alice
```

Пример набора действий для двух пользователей:

```bash
docker compose run --rm client services.cli event view p001 --user alice
docker compose run --rm client services.cli event cart p001 --user alice
docker compose run --rm client services.cli event purchase p002 --user alice

docker compose run --rm client services.cli event view p003 --user bob
docker compose run --rm client services.cli event cart p003 --user bob
docker compose run --rm client services.cli event purchase p004 --user bob
```

Запросы сначала сохраняются в PostgreSQL (`client_requests` и `outbox`), после чего outbox-процесс публикует события в Kafka. Такой подход снижает риск потери события между записью запроса в базу и отправкой в Kafka.

![События CLIENT API для пользователей Alice и Bob](screenshots/client-api-events.png)

![Поиск товара через CLIENT API по запросу XYZ](screenshots/client-api-search.png)

## 9. Хранение данных и аналитика

### 9.1. PostgreSQL

PostgreSQL хранит актуальный каталог, запросы и события клиентов, offsets обработчиков и рекомендации. Сервис каталога обновляет состояние товаров из `products.filtered`, а сервис чтения рекомендаций сохраняет результаты из `recommendations`.

![Таблицы PostgreSQL](screenshots/postgresql-tables.png)

### 9.2. Kafka Connect

Kafka Connect FileStreamSink записывает события из `products.filtered` в файл `/debug/products.jsonl`. Этот файл используется как журнал для проверки доставки событий и **не является источником актуального состояния каталога**. После позднего запрета в журнале могут присутствовать и исходная запись товара, и последующий tombstone. Актуальное состояние каталога хранится в PostgreSQL.

### 9.3. HDFS

Данные из второго Kafka-кластера сохраняются в HDFS. Для учебного стенда используются NameNode и DataNode.

![Состояние DataNode HDFS](screenshots/hdfs-datanode.png)

### 9.4. Apache Spark и рекомендации

Spark обрабатывает события пользователей из HDFS. Для оценки интереса к категориям используются веса:

| Действие | Вес |
|---|---:|
| Просмотр (`view`) | 1 |
| Корзина (`cart`) | 3 |
| Покупка (`purchase`) | 5 |
| Отзыв (`review`) | 2 |

По накопленным баллам выбираются три товара для каждого пользователя. Результат публикуется в Kafka topic `recommendations` второго кластера и сохраняется в PostgreSQL.

Запустить аналитическую обработку:

```bash
docker compose --profile tools run --rm analytics
```

Получить рекомендации:

```bash
docker compose run --rm client services.cli recommend --user alice
docker compose run --rm client services.cli recommend --user bob
```

![Результаты персональных рекомендаций](screenshots/personalized-recommendations.png)

### 9.5. Интеграционная проверка данных

После загрузки товаров и событий проверяется состояние PostgreSQL, outbox, репликация во второй Kafka-кластер, наличие данных в HDFS и запись Kafka Connect.

![Результат проверки интеграции данных](screenshots/data-integration-verification.png)

## 10. Мониторинг и оповещения

### 10.1. Мониторинг Kafka

JMX Exporter подключён к каждому из шести брокеров. Prometheus собирает метрики с интервалом 5 секунд. В Grafana автоматически создаются datasource и dashboard для просмотра доступности брокеров, состояния реплик, сетевой активности и других метрик Kafka.

| Сервис | Адрес |
|---|---|
| Grafana | http://localhost:3000/d/marketplace-kafka |
| Prometheus | http://localhost:9090 |
| Alertmanager | http://localhost:9093 |
| HDFS NameNode | http://localhost:9870 |
| Kafka Connect | http://localhost:8083/connectors |
| Список запретов | http://localhost:8090/bans |

Учётная запись Grafana для локального учебного стенда: `admin` / `marketplace-demo`.

![Проверка Prometheus, JMX и Grafana](screenshots/monitoring-validation.png)

### 10.2. Проверка Alertmanager

Для недоступности брокера создано правило `KafkaBrokerDown`. Если Prometheus не получает метрики брокера в течение 15 секунд, формируется alert. Alertmanager отправляет HTTP-уведомление в локальный сервис `alert-receiver`. Receiver сохраняет уведомления в `evidence/alerts.jsonl`.

Проверены оба состояния:

- `firing` — брокер `primary-3` остановлен, Prometheus обнаружил недоступность, Alertmanager отправил уведомление;
- `resolved` — брокер `primary-3` восстановлен, Alertmanager отправил уведомление о разрешении инцидента.

Ручная проверка в Windows PowerShell:

```powershell
# Запомнить время начала теста и остановить один брокер
$alertSince = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
docker compose stop primary-3

# Проверить доставку firing
docker compose run --rm verify alerts --since $alertSince --status firing

# Зафиксировать время проверки восстановления, затем запустить брокер
$resolvedSince = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
docker compose start primary-3
docker compose ps primary-3

# После восстановления проверить resolved
Start-Sleep -Seconds 15
docker compose run --rm verify alerts --since $resolvedSince --status resolved
```

Проверка `firing` завершилась сообщением `PASS Alertmanager delivered firing`, проверка `resolved` — `PASS Alertmanager delivered resolved`.

<details>
<summary>Скриншоты — исходное состояние, firing и resolved</summary>

![Доступность всех шести JMX targets до теста](screenshots/alertmanager-baseline.png)

![Уведомление Alertmanager firing](screenshots/alertmanager-firing.png)

![Уведомление Alertmanager resolved](screenshots/alertmanager-resolved.png)
</details>

## 11. Проверка проекта

Для автоматизированного запуска основного демонстрационного сценария и интеграционных проверок используются скрипты:

```bash
# Демонстрация: запрет p006, загрузка товаров, события клиентов и рекомендации
bash scripts/demo.sh

# Интеграционные проверки, включая проверку отказа брокера и alerting
bash scripts/verify.sh
```

В ходе проверки проекта подтверждены следующие результаты:

- запущены два Kafka-кластера, каждый с тремя брокерами в KRaft;
- проверены TLS и ACL;
- проверены три партиции, RF=3 и `min.insync.replicas=2`;
- Kafka Streams удаляет запрещённый товар из актуального каталога;
- MirrorMaker 2 копирует разрешённый каталог и события клиентов во второй кластер;
- данные доступны в PostgreSQL и HDFS;
- Kafka Connect записывает журнал событий каталога;
- Spark рассчитывает персональные рекомендации и публикует их в Kafka;
- все шесть JMX targets доступны, метрики Kafka поступают в Prometheus;
- Alertmanager доставляет уведомления `firing` и `resolved` при остановке и восстановлении `primary-3`.

![Результат полной интеграционной проверки после чистого запуска](screenshots/final-integration-verification.png)

Подробные примеры команд и ожидаемых результатов находятся в [examples/walkthrough.md](examples/walkthrough.md). Таблица соответствия реализации критериям задания находится в [examples/acceptance.md](examples/acceptance.md). Дополнительное описание технических решений — в [docs/implementation.md](docs/implementation.md).

## 12. Остановка проекта

Остановить и удалить контейнеры, сохранив данные в Docker volumes:

```bash
bash scripts/stop.sh
```

Для полного удаления контейнеров и тестовых данных в volumes:

```bash
docker compose down -v
```

Команда с `-v` удаляет данные PostgreSQL, Kafka и HDFS. Использовать её следует только при необходимости начать работу с чистого стенда.

## 13. Ограничения и примечания по безопасности

Проект предназначен для демонстрации технологий и проверки интеграции. Все контейнеры работают на одном Docker-хосте, поэтому репликация Kafka не защищает от отказа самого хоста. В HDFS используется один DataNode с replication factor 1 — это упрощённая учебная конфигурация.

Kafka Connect File Sink предназначен для отладки и хранения журнала событий. Источником актуального состояния каталога является PostgreSQL. Алгоритм рекомендаций — простая пакетная аналитика на основе весов событий, а не модель машинного обучения.

Сертификаты и пароли генерируются для локального учебного стенда. Не используйте эти настройки и учётные данные в production. Не публикуйте приватные ключи, сертификаты с закрытыми ключами и реальные секреты в открытом репозитории.
