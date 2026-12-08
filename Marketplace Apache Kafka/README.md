# Kafka Cluster
## 1. Описание
Развернут локальный Kafka кластер с использованием Docker Compose.
В Kafka кластер входят:
- ZooKeeper (Для координации брокеров)
- Kafka broker 1
- Kafka broker 2
- Kafka broker 3
- Kafka UI (Веб интерфейс для управления кластером)

## 2. Запуск кластера
- Для запуска необходимо перейти в директорию проекта, где находится docker-compose.yml и выполнить команду:

[![Запуск кластера](Screenshots/Введение/Запуск_кластера.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/fbfd2ebb62be00f504448434ff45aa0dbcacacc6/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%97%D0%B0%D0%BF%D1%83%D1%81%D0%BA_%D0%BA%D0%BB%D0%B0%D1%81%D1%82%D0%B5%D1%80%D0%B0.png) *docker compose up -d*

- Для проверки состояния контейнеров:
[![Проверка состояния контейнеров](Screenshots/Введение/Проверка%20состояния%20контейнеров.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%9F%D1%80%D0%BE%D0%B2%D0%B5%D1%80%D0%BA%D0%B0%20%D1%81%D0%BE%D1%81%D1%82%D0%BE%D1%8F%D0%BD%D0%B8%D1%8F%20%D0%BA%D0%BE%D0%BD%D1%82%D0%B5%D0%B9%D0%BD%D0%B5%D1%80%D0%BE%D0%B2.png) (Все сервисы должны находится в статусе UP) - *docker compose ps*

## 3. Проверка работы Kafka
- Для просмотра запущенных контейнеров:
[![Проверка запущенных контейнеров](Screenshots/Введение/Проверка%20запущенных%20контейнеров.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%9F%D1%80%D0%BE%D0%B2%D0%B5%D1%80%D0%BA%D0%B0%20%D0%B7%D0%B0%D0%BF%D1%83%D1%89%D0%B5%D0%BD%D0%BD%D1%8B%D1%85%20%D0%BA%D0%BE%D0%BD%D1%82%D0%B5%D0%B9%D0%BD%D0%B5%D1%80%D0%BE%D0%B2.png) - *docker ps*
- Для получения списка топиков:
[![Список топиков](Screenshots/Введение/Список%20топиков.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%A1%D0%BF%D0%B8%D1%81%D0%BE%D0%BA%20%D1%82%D0%BE%D0%BF%D0%B8%D0%BA%D0%BE%D0%B2.png) (Если топики ещё не созданы, команда вернёт пустой список.) - *docker exec -it kafka1 kafka-topics --list --bootstrap-server localhost:29092*

## 4. Параметры конфигурации
- Основные параметры, используемые при настройке Kafka:
KAFKA_BROKER_ID                      | Уникальный идентификатор брокера
KAFKA_ZOOKEEPER_CONNECT              | Адрес подключения к ZooKeeper
KAFKA_LISTENERS                      | Адреса и порты для входящих подключений
KAFKA_ADVERTISED_LISTENERS           | Адреса брокеров, передаваемые клиентам
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP | Определение протокола подключения
KAFKA_INTER_BROKER_LISTENER_NAME     | Listener для взаимодействия между брокерами

- для ZooKeeper:
ZOOKEEPER_CLIENT_PORT                | порт подключения клиентов
ZOOKEEPER_TICK_TIME                  | базовая единица времени ZooKeeper

## 5. Проверка через Kafka UI
- Для проверки состояния кластера необходимо открыть браузер и перейти по адресу: http://localhost:8080
[![Kafka UI](Screenshots/Введение/Kafka%20UI.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/Kafka%20UI.png)

## 6. Просмотр логов
- Для просмотра логов отдельного брокера:
[![Проверка логов брокера](Screenshots/Введение/Проверка%20логов%20брокера.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%9F%D1%80%D0%BE%D0%B2%D0%B5%D1%80%D0%BA%D0%B0%20%D0%BB%D0%BE%D0%B3%D0%BE%D0%B2%20%D0%B1%D1%80%D0%BE%D0%BA%D0%B5%D1%80%D0%B0.png) - *docker logs kafka1*
- Для просмотра логов всех сервисов:
[![Просмотр логов всех сервисов](Screenshots/Введение/Для%20просмотра%20логов%20всех%20сервисов.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%94%D0%BB%D1%8F%20%D0%BF%D1%80%D0%BE%D1%81%D0%BC%D0%BE%D1%82%D1%80%D0%B0%20%D0%BB%D0%BE%D0%B3%D0%BE%D0%B2%20%D0%B2%D1%81%D0%B5%D1%85%20%D1%81%D0%B5%D1%80%D0%B2%D0%B8%D1%81%D0%BE%D0%B2.png) - *docker compose logs*

## 7. Остановка кластера
- Для остановки и удаления контейнеров:
[![Остановка кластера](Screenshots/Введение/Остановка%20кластера.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3fb202cd52d24fd66bd9db87c070bc55685facdf/Marketplace%20Apache%20Kafka/Screenshots/%D0%92%D0%B2%D0%B5%D0%B4%D0%B5%D0%BD%D0%B8%D0%B5/%D0%9E%D1%81%D1%82%D0%B0%D0%BD%D0%BE%D0%B2%D0%BA%D0%B0%20%D0%BA%D0%BB%D0%B0%D1%81%D1%82%D0%B5%D1%80%D0%B0.png) - *docker compose down*


# Практическая работа №1
## 1. Описание
Разработка Python сервиса для отправки и обработки заказов через Kafka.

В приложении используются:
- Producer - отправка заказов.
- SingleMessageConsumer - обработка по одному сообщению.
- BatchMessageConsumer - пакетная обработка сообщении.

## 2. Создание топика
- Создание топика orders с 3 партициями и 2 репликами:
[![Создание топика](Screenshots/Практическая%20Работа%201/Создание%20топика.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/2e527f446efdc73a8bf7bf73e9b72b311ba8c0a4/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/%D0%A1%D0%BE%D0%B7%D0%B4%D0%B0%D0%BD%D0%B8%D0%B5%20%D1%82%D0%BE%D0%BF%D0%B8%D0%BA%D0%B0.png) - *docker exec kafka1 kafka-topics --create --topic orders --partitions 3 --replication-factor 2 --bootstrap-server localhost:29092*

- Проверка наличия топика:
[![Проверка параметров топика](Screenshots/Практическая%20Работа%201/Проверка%20параметров%20топика.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/2e527f446efdc73a8bf7bf73e9b72b311ba8c0a4/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/%D0%9F%D1%80%D0%BE%D0%B2%D0%B5%D1%80%D0%BA%D0%B0%20%D0%BF%D0%B0%D1%80%D0%B0%D0%BC%D0%B5%D1%82%D1%80%D0%BE%D0%B2%20%D1%82%D0%BE%D0%BF%D0%B8%D0%BA%D0%B0.png) - *docker exec kafka1 kafka-topics --describe --topic orders --bootstrap-server localhost:29092*

## 3. Структура приложения
Приложение состоит из:
- order.py - класс Order, описывающий структуру заказа.
- producer.py - Producer, который формирует и отправляет заказы в Kafka.
- single_message_consumer.py - Consumer, который получает и обрабатывает сообщения по одному.
- batch_message_consumer.py - Consumer, который получает и обрабатывает сообщения пачками по 10.
- main.py - основной файл приложения, запускающий Producer и оба Consumer.

## 4. Реализация Producer
Producer создает заказы со случайными именами покупателей и суммой. После чего отправляет их в топик orders.
Перед отправкой ивент заказа преобразуется в JSON, а затем в байтовый формат.
Для обеспечения гарантии доставки сообщения были добавлены:
- acks=all - ожидание подтверждения от всех реплик.
- retries=5 - кол-во повторных попыток отправки в случае ошибки.

Для получения результата доставки используется callback delivery_report.
[![Delivery report](Screenshots/Практическая%20Работа%201/delivery_report.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/2e527f446efdc73a8bf7bf73e9b72b311ba8c0a4/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/delivery_report.png)

## 5. Реализация Consumer
### 5.1 SingleMessageConsumer
Первый consumer получает сообщения из топика orders по одному, десериализирует JSON и имитирует отправку уведомлении о покупке.

Основные параметры:
- group.id=notifications - идентификатор consumer группы.
- enable.auto.commit=True - автоматическое подтверждение offset.
- auto.offset.reset=earliest - чтение с начала топика.

[![SingleMessageConsumer](Screenshots/Практическая%20Работа%201/SingleMessageConsumer.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/6888c5a5c8ab10084b17e188d26b88d5db4753a1/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/SingleMessageConsumer.png)

### 5.2 BatchMessageConsumer
Второй consumer получает сообщения из Kafka, накапливает минимум 10 сообщений и обрабатывает их. Если за один вызов consume() пришло меньше 10 сообщений, консьюмер продолжает получать сообщения до заполнения пачки.

Основные параметры:
- group.id=bonuses - идентификатор consumer группы.
- enable.auto.commit=False - отключение автоматического подтверждения offset.
- fetch.min.bytes=1024 - минимальный объем данных для ответа брокера.
- fetch.wait.max.ms=1000 - максимальное время ожидания данных.

После полной обработки вызывается consumer.commit(asynchronous=False). 
[![BatchMessageConsumer](Screenshots/Практическая%20Работа%201/BatchMessageConsumer.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/2e527f446efdc73a8bf7bf73e9b72b311ba8c0a4/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/BatchMessageConsumer.png)

## 6. Запуск приложения
Для запуска приложения в двух экземплярах используется docker compose.

- Команда для запуска:
*docker compose up -d --build --scale marketplace=2*

- Для проверки:
*docker compose ps*

В результате должны быть запущены два экземпляра Python приложения, три Kafka брокера, ZooKeeper и Kafka UI.
[![Запущенные сервисы](Screenshots/Практическая%20Работа%201/Запущенные%20сервисы.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/2e527f446efdc73a8bf7bf73e9b72b311ba8c0a4/Marketplace%20Apache%20Kafka/Screenshots/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D0%A0%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%201/%D0%97%D0%B0%D0%BF%D1%83%D1%89%D0%B5%D0%BD%D0%BD%D1%8B%D0%B5%20%D1%81%D0%B5%D1%80%D0%B2%D0%B8%D1%81%D1%8B.png)

## 7. Проверка работы приложения
Для просмотра логов приложения используется:
*docker compose logs --tail=100 marketplace*

В логах можно увидеть:
- Отправку заказов Producer.
- Получение сообщений SingleMessageConsumer.
- Обработку сообщений BatchMessageConsumer.
- Подтверждение доставки сообщений и получение offset.

## 8. Остановка приложения
Для остановки контейнеров используется:
*docker compose down*
