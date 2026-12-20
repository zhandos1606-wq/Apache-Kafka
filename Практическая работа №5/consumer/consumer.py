
import json
from confluent_kafka import Consumer, KafkaError

config = {
    "bootstrap.servers": "127.0.0.1:9094,127.0.0.1:9095,127.0.0.1:9096",
    "group.id": "practical-work-5-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True
}

topics = [
    "customers.public.users",
    "customers.public.orders"
]

consumer = Consumer(config)
consumer.subscribe(topics)

print("Kafka Consumer started")
print(f"Subscribed to: {topics}")

operations = {
    "r": "SNAPSHOT",
    "c": "INSERT",
    "u": "UPDATE",
    "d": "DELETE"
}

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue

            print(f"Kafka error: {msg.error()}")
            continue

        try:
            raw_value = msg.value()
            
            if raw_value is None:
                 print(f"Tombstone received from {msg.topic()}")
                 continue
            
            raw_data = raw_value.decode("utf-8")
            record = json.loads(raw_data)

            # Получаем payload из сообщения Debezium
            # Если schema отсутствует, используем всю запись
            event = record.get("payload", record)

            source = event.get("source") or {}
            operation = event.get("op", "unknown")

            print("\n" + "=" * 50)
            print(f"Topic: {msg.topic()}")
            print(f"Table: {source.get('table', 'unknown')}")
            print(f"Operation: {operations.get(operation, operation)}")
            print(f"Partition: {msg.partition()}")
            print(f"Offset: {msg.offset()}")

            print("\nBefore:")
            print(json.dumps(
                event.get("before"),
                indent=4,
                ensure_ascii=False
            ))

            print("\nAfter:")
            print(json.dumps(
                event.get("after"),
                indent=4,
                ensure_ascii=False
            ))

        except (UnicodeDecodeError, json.JSONDecodeError, AttributeError) as error:
            print(f"Message processing error: {error}")

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()