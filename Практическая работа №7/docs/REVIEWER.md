# Проверка практической работы

В этой версии фактически проверен **локальный** стенд Windows + Ubuntu WSL2 + Docker Desktop. Yandex Cloud в рамках этого прогона не разворачивался. Облачная конфигурация Terraform приведена отдельно и не является доказательством облачного запуска.

## 1. Подготовка

Нужны Docker Desktop с работающим Docker Engine, Ubuntu в WSL2, Docker Compose, Bash, Python 3 и доступ в интернет для загрузки образов.

Откройте Ubuntu (WSL2), перейдите в каталог проекта и проверьте конфигурацию:

```bash
cd "/mnt/c/Users/<WindowsUser>/Desktop/Apache Kafka/Практическая работа №7"
docker info
docker compose -f docker-compose.yml -f compose.local.yml config --quiet
bash scripts/check-prerequisites.sh local
```

Не задавайте `COMPOSE_FILE`: все локальные команды используют два файла явно через `-f docker-compose.yml -f compose.local.yml`. Это важно для воспроизводимости в Docker Desktop/WSL2.

## 2. Полная автоматическая проверка

Из корня проекта в Ubuntu/WSL2:

```bash
bash scripts/verify.sh local
cat evidence/local/result.txt
```

Скрипт создаёт или проверяет топики, ждёт готовности Schema Registry и HDFS, регистрирует JSON Schema, отправляет шесть сообщений, читает их Python Consumer и стандартным `kafka-console-consumer.sh`, затем записывает их в HDFS и проверяет результат.

Schema Registry проверяется из временного контейнера приложения по адресу `http://schema-registry:8081`. Не используйте `http://localhost:8081` из WSL: при Docker VMM опубликованный порт проверялся из Windows PowerShell, а из Ubuntu WSL `localhost` не был доступен.

Для ручной проверки REST API откройте Windows PowerShell в корне проекта:

```powershell
curl.exe -i http://127.0.0.1:8081/subjects
curl.exe -i -X GET http://127.0.0.1:8081/subjects/orders-value/versions
```

Ожидаются HTTP 200, subject `orders-value` и версия `[1]`.

## 3. Ручная проверка результатов

В Ubuntu/WSL2:

```bash
docker compose -f docker-compose.yml -f compose.local.yml ps

docker compose -f docker-compose.yml -f compose.local.yml exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders

docker compose -f docker-compose.yml -f compose.local.yml run --rm -T cli \
  '/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic orders --group practicum7-console-audit --consumer-property auto.offset.reset=earliest --max-messages 6 --timeout-ms 60000 --property print.partition=true --property print.offset=true'

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \
  hdfs dfs -ls -R /events/orders

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \
  hdfs dfs -cat '/events/orders/*/*.json'

docker compose -f docker-compose.yml -f compose.local.yml exec -T namenode \
  hdfs fsck /events/orders -files -blocks -locations
```

Веб-интерфейс HDFS доступен в Windows по адресу http://127.0.0.1:9870.

## 4. Остановка локального стенда

Остановить контейнеры, сохранив данные в именованных томах:

```bash
docker compose -f docker-compose.yml -f compose.local.yml down
```

Удалить контейнеры и все данные Kafka/HDFS:

```bash
docker compose -f docker-compose.yml -f compose.local.yml down -v
```

Команду `down -v` выполняйте только после сохранения всех логов и скриншотов.

## 5. Облачный вариант

Terraform-конфигурация и отдельные инструкции находятся в `terraform/`. Облачный запуск в данном проектном прогоне не выполнялся. Не записывайте локальные скриншоты и логи в `evidence/cloud/` и не представляйте `terraform plan` как созданный облачный кластер. Для реального запуска Managed Kafka понадобятся доступный стартовый грант/платёжный аккаунт, квоты и отдельные фактические скриншоты после `terraform apply`.

Перед сдачей можно сверить уже сохранённый набор локальных доказательств, не запуская контейнеры:

```bash
python3 scripts/check-results.py evidence/local demo
cat evidence/local/result.txt
```

Эта проверка сравнивает результаты Producer, Python Consumer, Console Consumer и HDFS, а также настройки топика, Schema Registry и статус FSCK. Она не подменяет запуск кластера и не подтверждает Yandex Cloud deployment.

## 6. Где находятся доказательства

- `screenshots/` — скриншоты фактического локального запуска;
- `evidence/local/` — логи Producer, Consumer, Console Consumer, Schema Registry, Kafka и HDFS;
- `evidence/local/verification-summary.txt` — сводка сверки результатов.
