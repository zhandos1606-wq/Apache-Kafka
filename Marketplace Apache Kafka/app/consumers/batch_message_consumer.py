import json
import os
import logging

from confluent_kafka import Consumer

class BatchMessageConsumer:

    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "group.id": "bonuses", # Идентификатор группы консьюмера
            "auto.offset.reset": "earliest", # Чтение с начала топика, если нет сохранённых offset
            "enable.auto.commit": False, # Отключаем автоматическое подтверждение offset
            
            "fetch.min.bytes": 1024, # Минимальный объем данных для ответа брокера
            "fetch.wait.max.ms": 1000 # Максимальное время ожидания данных брокером
        })

    def start(self):
        # Подписываемся на топик orders
        self.consumer.subscribe(["orders"])

        print("BatchMessageConsumer запущен")

        try:
            while True:
                batch = []

                # Собираем минимум 10 сообщений
                while len(batch) < 10:
                    try:
                        messages = self.consumer.consume(
                            num_messages=10 - len(batch),
                            timeout=1.0
                        )
                    except Exception as e:
                        logging.error(f"Ошибка получения пачки: {e}")
                        continue

                    for message in messages:
                        if message.error():
                            logging.error(f"Ошибка получения сообщения: {message.error()}")
                            continue

                        batch.append(message)

                # Обрабатываем полученную пачку
                for message in batch:
                    try:
                        order = json.loads(
                            message.value().decode("utf-8")
                        )

                        print(
                            f"Начисление бонусов за заказ "
                            f"{order['order_id']}"
                        )

                    except Exception as e:
                        logging.error(f"Ошибка обработки сообщения: {e}")

                # Подтверждаем offset после обработки всей пачки
                self.consumer.commit(asynchronous=False)

                print(f"Обработано сообщений: {len(batch)}")

        except KeyboardInterrupt:
            print("BatchMessageConsumer остановлен")

        finally:
            self.consumer.close()
