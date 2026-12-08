import json
import logging
import os

from confluent_kafka import Consumer

class SingleMessageConsumer:

    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "group.id": "notifications", # Идентификатор группы консьюмера
            "auto.offset.reset": "earliest", # Чтение с начала топика, если у группы нет сохранённых offset
            "enable.auto.commit": True # Включаем автоматическое подтверждение offset
        })

    def start(self):
        # Подписываемся на топик orders
        self.consumer.subscribe(["orders"])

        print("SingleMessageConsumer запущен")

        try:
            while True:
                # Получаем одно сообщение
                message = self.consumer.poll(1.0)

                if message is None:
                    continue

                if message.error():
                    logging.error(f"Ошибка получения сообщения: {message.error()}")
                    continue

                try:
                    # Преобразуем байты обратно в JSON
                    order = json.loads(message.value().decode("utf-8"))

                    print(f"Получен заказ: {order}")
                    print(f"Уведомление: заказ {order['order_id']} оформлен")

                except Exception as error:
                    logging.error(f"Ошибка обработки сообщения: {error}")

        except KeyboardInterrupt:
            print("Consumer остановлен")

        finally:
            self.consumer.close()