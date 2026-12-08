import json
import os
from confluent_kafka import Producer

class OrderProducer:

    def __init__(self):
        self.producer = Producer({
            "bootstrap.servers": os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "acks": "all", # Ожидание подтверждения от всех реплик
            "retries": 5 # Количество повторных попыток отправки
        })

    def send_order(self, order):
        try:
            # Преобразуем заказ в JSON
            message = json.dumps(
                order.to_dict(),
                ensure_ascii=False
            )

            # Отправляем сообщение в Kafka
            self.producer.produce(
                "orders",
                value=message.encode("utf-8"),
                on_delivery=self.delivery_report
            )

            # Обрабатываем события доставки
            self.producer.poll(0)
            print(f"Заказ добавлен в очередь: {message}")

        except Exception as e:
            print(f"Ошибка отправки: {e}")

    # Callback для проверки результата доставки
    def delivery_report(self, error, message):
        if error:
            print(f"Ошибка доставки: {error}")
        else:
            print(f"Заказ доставлен в Kafka. Offset: {message.offset()}")

    def close(self):
        # Ожидаем завершения отправки оставшихся сообщений
        self.producer.flush()