import os
import random
import time
import threading

from app.models.order import Order
from app.producer import OrderProducer
from app.consumers.single_message_consumer import SingleMessageConsumer
from app.consumers.batch_message_consumer import BatchMessageConsumer


# Список покупателей
customers = [
    "Жандос",
    "Саша",
    "Евгений",
    "Али",
    "Мерген",
    "Альтаир",
    "Бакдаулет",
    "Алена",
    "Анна",
    "Алексей"
]

def main():

    # Создаём два консьюмера
    single_consumer = SingleMessageConsumer()
    batch_consumer = BatchMessageConsumer()

    # Запускаем консьюмеры в отдельных потоках
    thread1 = threading.Thread(
        target=single_consumer.start,
        daemon=True
    )

    thread2 = threading.Thread(
        target=batch_consumer.start,
        daemon=True
    )

    thread1.start()
    thread2.start()

    # Даём консьюмерам время подключиться к Kafka
    time.sleep(2)

    # Создаём продюсера
    producer = OrderProducer()

    try:
        # Используем ID контейнера, чтобы заказы из разных экземпляров не повторялись
        instance_id = os.getenv("HOSTNAME", "local")
        # Отправляем 20 заказов
        for i in range(1, 21):

            order = Order(
                order_id=f"{instance_id}-{i}",
                customer=random.choice(customers),
                amount=random.randint(1000, 50000),
                status="created"
                )

            producer.send_order(order)
            time.sleep(0.5)

        print("Все заказы отправлены.")
        print("Консьюмеры продолжают работать. Для остановки нажмите Ctrl+C.")

        # Оставляем приложение работающим
        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("Приложение остановлено.")

    finally:
        producer.close()


if __name__ == "__main__":
    main()