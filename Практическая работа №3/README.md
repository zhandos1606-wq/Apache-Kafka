# Практическая работа 3 - сервис обмена сообщениями

## 1. Описание проекта
В данной практической работы разработан простой сервис обмена сообщениями на основе Apache Kafka и библиотеки Faust.

В приложении реализованы две основные функции:
- блокировка пользователей: получатель может запретить определённому пользователю отправлять ему сообщения;
- цензура сообщений: запрещённые слова автоматически маскируются перед отправкой сообщения получателю.

Список блокировок и список запрещённых слов можно обновлять через Kafka без перезапуска Faust.

## 2. Используемые технологии
- Python
- Apache Kafka
- ZooKeeper
- Faust Streaming
- RocksDB
- Docker Compose
- Kafka UI

## 3. Архитектура приложения
Kafka используется для передачи сообщений и событий управления. Faust читает данные из входных топиков, обновляет таблицы состояния и обрабатывает сообщения пользователей.

Общий процесс:
1. В топик *messages* поступают сообщения пользователей.
2. Faust проверяет, не заблокирован ли отправитель получателем:
     - Если отправитель заблокирован, сообщение отбрасывается.
     - Если блокировки нет, Faust проверяет текст на наличие запрещённых слов и маскирует найденные совпадения.
5. Обработанное сообщение отправляется в *filtered_messages*.

Агенты Faust обрабатывают события из *blocked_users* и *banned_words*, обновляя соответствующие таблицы.

## 4. Структура проекта
Назначение основных файлов:
- *core.py* - Создание и настройка Faust-приложения
- *main.py* - Импорт и регистрация агентов приложения
- *models.py* - Модели сообщений и событий
- *topics.py* - Описание Kafka-топиков и типов данных
- *tables.py* - Таблицы Faust для хранения состояния
- *block_manager.py* - Обработка событий блокировки и разблокировки
- *censorship.py* - Добавление и удаление запрещённых слов
- *message_processor.py* - Проверка блокировок, цензура и отправка обработанных сообщений

## 5. Развёртывание инфраструктуры
Инфраструктура разворачивается с помощью Docker Compose. В неё входят ZooKeeper, три Kafka-брокера, Kafka UI и Faust-приложение.

### 5.1. Запуск Kafka и Kafka UI
- В корневой папки проекта выполнить(powershell) или терминале редактора кода: *docker compose up -d*
- Проверить состояние контейнеров: *docker compose ps*
- Kafka UI доступен по адресу: *http://localhost:8080*

### 5.2. Запуск Faust
- Faust запускается отдельно через профиль *application* (powershell или терминале редактора кода): *docker compose --profile application up -d --build faust-app*
- Просмотр логов Faust: *docker compose logs -f faust-app*
- В Docker Compose для локального состояния Faust используется bind mount *./faust_data:/app/data*. Для возможности сохранять локальные файлы хранилища при рестарте контейнера.

## 6. Kafka-топики
Для работы приложения используются четыре топика:
- *messages* - Входящие сообщения пользователей
- *filtered_messages* - Сообщения после проверки блокировки и цензуры
- *blocked_users* - События блокировки и разблокировки пользователей
- *banned_words* - События добавления и удаления запрещённых слов

Топик `banned_words` добавлен для динамического обновления списка запрещённых слов.

Топики создаются с тремя партициями и двумя репликами. Выполняются команды (в powershell или терминале редактора кода):
- *docker exec kafka1 kafka-topics --create --topic messages --partitions 3 --replication-factor 2 --bootstrap-server kafka1:29092*
- *docker exec kafka1 kafka-topics --create --topic filtered_messages --partitions 3 --replication-factor 2 --bootstrap-server kafka1:29092*
- *docker exec kafka1 kafka-topics --create --topic blocked_users --partitions 3 --replication-factor 2 --bootstrap-server kafka1:29092*
- *docker exec kafka1 kafka-topics --create --topic banned_words --partitions 3 --replication-factor 2 --bootstrap-server kafka1:29092*

[![create-topic](screenshots/create-topic.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/b2f6b9a3da167912cd8187eb6e6781ecded087ce/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/create-topic.png)

Проверить список топиков:
- *docker exec kafka1 kafka-topics --list --bootstrap-server kafka1:29092*

[![topics-list](screenshots/topics-list.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/topics-list.png)

Посмотреть конфигурацию отдельного топика:
- *docker exec kafka1 kafka-topics --describe --topic messages --bootstrap-server kafka1:29092*

[![describe-topics](screenshots/describe-topics.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/describe-topics.png)

## 7. Реализация Faust

### 7.1. App
В *core.py* создаётся Faust приложение *messenger-app*. Для подключения к Kafka используется переменная окружения *KAFKA_BROKER*. Локальное состояние таблиц хранится через RocksDB *rocksdict* в директории */app/data*.

### 7.2. Models
В *models.py* описаны три модели:
- *Message* - сообщение между пользователями: идентификатор, отправитель, получатель и текст;
- *BlockUserEvent* - событие блокировки или разблокировки пользователя;
- *BannedWordEvent* - событие добавления или удаления запрещённого слова.

Модели используются Faust для преобразования данных Kafka в объекты Python и обратно.

### 7.3. Topics
В *topics.py* описаны четыре Kafka-топика. Для каждого указаны тип ключа и модель значения.

Для *messages* и *filtered_messages* используется модель *Message*. Для *blocked_users* используется *BlockUserEvent*, для *banned_words* - *BannedWordEvent*.

### 7.4. Tables
В *tables.py* созданы две таблицы:
- *blocked_users_table* - хранит список пользователей, заблокированных каждым получателем;
- *banned_words_table* - хранит запрещённые слова и их статус.

*blocked_users_table* создана через *app.Table*, а *banned_words_table* - через *app.GlobalTable*, чтобы общий список запрещённых слов был доступен обработчикам приложения.
Состояние таблиц сохраняется локально и синхронизируется с Kafka через Changelog-топики. При восстановлении Faust загружает сохранённое состояние.

### 7.5. Agents
В приложении используются три агента:
- *manage_blocked_users* - Добавляет пользователя в список блокировок или удаляет его из списка
- *manage_banned_words* - Добавляет запрещённое слово или снимает с него запрет
- *process_messages* - Проверяет отправителя, маскирует запрещённые слова и отправляет результат в выходной топик

Если отправитель находится в списке блокировок получателя, сообщение не отправляется в *filtered_messages*. Если блокировки нет, текст проверяется на запрещённые слова. Найденные совпадения заменяются звёздочками с сохранением длины совпадения.

## 8. Тестирование
Для тестирования используются Kafka Console Producer и Kafka Console Consumer. Команды ниже выполняются в PowerShell или в терминале редактора кода.

При отправке событий сначала дождаться соответствующего сообщения в логах Faust. После этого отправлять следующее событие или сообщение, чтобы проверяемое состояние уже было обновлено.

### 8.1. Добавление запрещённого слова

Запустить Producer: *docker exec -it kafka1 kafka-console-producer --bootstrap-server kafka1:29092 --topic banned_words --property "parse.key=true" --property "key.separator=:"*
Отправить событие: *плохое слово:{"word":"плохое слово","action":"add"}*
Ожидаемое поведение: Faust добавляет фразу в *banned_words_table*.
[![Bad-word-add](screenshots/Bad-word-add.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/Bad-word-add.png)

### 8.2. Блокировка пользователя

Запустить Producer: *docker exec -it kafka1 kafka-console-producer --bootstrap-server kafka1:29092 --topic blocked_users --property "parse.key=true" --property "key.separator=:"*
Отправить событие: *жандос:{"user_id":"жандос","blocked_user_id":"альтаир","action":"block"}*
Ожидаемое поведение: пользователь *альтаир* добавляется в список блокировок пользователя *жандос*.
[![first-ban](screenshots/first-ban.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/first-ban.png)

### 8.3. Проверка блокировки
Запустить Producer: *docker exec -it kafka1 kafka-console-producer --bootstrap-server kafka1:29092 --topic messages --property "parse.key=true" --property "key.separator=:"Я*
Отправить сообщение от заблокированного пользователя: *жандос:{"message_id":"msg-001","sender_id":"альтаир","recipient_id":"жандос","text":"плохое слово!!!"}*
Ожидаемое поведение: Faust отклоняет сообщение. Оно не должно появиться в *filtered_messages*.
[![msg-001](screenshots/msg-001.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/msg-001.png)

[![faust-msg-001](screenshots/faust-msg-001.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/faust-msg-001.png)

### 8.4. Проверка цензуры

В том же Producer для *messages* отправить сообщение от пользователя, который не заблокирован: *жандос:{"message_id":"msg-002","sender_id":"али","recipient_id":"жандос","text":"Эй, плохое слово!"}*
Ожидаемое поведение: фраза *плохое слово* заменяется звёздочками. Само сообщение отправляется в *filtered_messages*.
[![msg-002](screenshots/msg-002.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/msg-002.png)

[![faust-msg-002](screenshots/faust-msg-002.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/faust-msg-002.png)

[![filtered_messages-msg-002](screenshots/filtered_messages-msg-002.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/filtered_messages-msg-002.png)

### 8.5. Проверка выходного топика

Запустить Consumer: *docker exec -it kafka1 kafka-console-consumer --bootstrap-server kafka1:29092 --topic filtered_messages --from-beginning --property print.key=true --property key.separator=:*
В выходном топике должны находиться только сообщения, прошедшие проверку. Сообщение от заблокированного пользователя отсутствует, а запрещённые слова в остальных сообщениях замаскированы (это мы можем увидеть на скриншоте выше. msg-001 отсутствует).

### 8.6. Проверка сохранения состояния после перезапуска

После добавления пользователя в список блокировок и запрещённого слова перезапустить Faust: *docker compose restart faust-app*
Проверить логи: *docker compose logs -f faust-app*
После восстановления состояния отправить новое сообщение от ранее заблокированного пользователя: *жандос:{"message_id":"msg-003","sender_id":"альтаир","recipient_id":"жандос","text":"Привет, проверка после перезапуска faust"}*

[![msg-003](screenshots/msg-003.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/msg-003.png)

Ожидаемое поведение: Faust отклоняет сообщение, так как информация о блокировке сохранилась после перезапуска приложения.

[![faust-msg-003](screenshots/faust-msg-003.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/faust-msg-003.png)

### 8.7. Разблокировка пользователя

Запустить Producer для *blocked_users* и отправить: *жандос:{"user_id":"жандос","blocked_user_id":"альтаир","action":"unblock"}*

[![unban](screenshots/unban.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/unban.png)

После подтверждения обработки отправить новое сообщение от *альтаир* в *messages*: *жандос:{"message_id":"msg-005","sender_id":"альтаир","recipient_id":"жандос","text":"Снова могу отправлять сообщения!"}*

[![msg-005](screenshots/msg-005.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/msg-005.png)

[![faust-msg-005](screenshots/faust-msg-005.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/c918fc8fcf5a175e8e14efe7e9f2063cc90ec88e/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/faust-msg-005.png)

Ожидаемое поведение: сообщение проходит проверку и появляется в *filtered_messages*.

[![filtered_messages-msg-005](screenshots/filtered_messages-msg-005.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/filtered_messages-msg-005.png)

### 8.8. Удаление запрещённого слова

Запустить Producer для *banned_words* и отправить: *плохое слово:{"word":"плохое слово","action":"remove"}*

[![Bad-word-remove](screenshots/Bad-word-remove.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/Bad-word-remove.png)

После подтверждения обработки отправить новое сообщение: *жандос:{"message_id":"msg-006","sender_id":"али","recipient_id":"жандос","text":"Теперь плохое слово не должно маскироваться!"}*

[![msg-006.png](screenshots/msg-006.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/msg-006.png)

Ожидаемое поведение: фраза больше не маскируется.

[![faust-msg-006.png](screenshots/faust-msg-006.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/faust-msg-006.png)

[![filtered_messages-msg-006.png](screenshots/filtered_messages-msg-006.png)](https://github.com/zhandos1606-wq/Apache-Kafka/blob/3ae28c0959bd012617afea774bec1da87da39d92/%D0%9F%D1%80%D0%B0%D0%BA%D1%82%D0%B8%D1%87%D0%B5%D1%81%D0%BA%D0%B0%D1%8F%20%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D0%B0%20%E2%84%963/screenshots/filtered_messages-msg-006.png)


## 9. Остановка проекта
Остановить контейнеры: *docker compose down*
Локальные данные в папке *faust_data* сохраняются отдельно от контейнера.
