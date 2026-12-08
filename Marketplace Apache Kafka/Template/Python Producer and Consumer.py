#PRODUCER
from confluent_kafka import Producer


# Конфигурация продюсера – адрес сервера
conf = {
    "bootstrap.servers": "localhost:9092",
} 
# Создание продюсера
producer = Producer(conf)

# Отправка сообщения
producer.produce(
    topic="some-topic",
    key="key-1",
    value="message-1",
)
# Ожидание завершения отправки всех сообщений
producer.flush()



# CONSUMER
from confluent_kafka import Consumer


# Настройка консьюмера – адрес сервера
conf = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "my-group",
    "auto.offset.reset": "earliest",
}
# Создание консьюмера
consumer = Consumer(conf)

# Подписка на топик
consumer.subscribe(["some-topic"])

# Чтение сообщений в бесконечном цикле
try:
    while True:
        # Получение сообщений
        msg = consumer.poll(0.1)

        if msg is None:
            continue
        if msg.error():
            print(f"Ошибка: {msg.error()}")
            continue

        key = msg.key().decode("utf-8")
        value = msg.value().decode("utf-8")
        print(f"Получено сообщение: {key=}, {value=}, offset={msg.offset()}")
finally:
    # Закрытие консьюмера
    consumer.close()
