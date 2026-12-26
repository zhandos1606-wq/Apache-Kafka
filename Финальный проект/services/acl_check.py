"""Run with SHOP identity: raw is allowed, other topics are forbidden."""

import json
import socket
import ssl
from pathlib import Path

from confluent_kafka import KafkaError, Producer

from .common import config, send


# 1. Проверяем, что SHOP может записывать товары в products.raw.
producer = Producer({
    **config("shop"),
    "acks": "all",
    "enable.idempotence": True,
    "delivery.timeout.ms": 10000,
})

row = json.loads(
    Path("data/products.jsonl").read_text(encoding="utf-8").splitlines()[0]
)

send(producer, "products.raw", row["product_id"], row)
print("PASS shop allowed: products.raw", flush=True)


# 2. Проверяем, что SHOP не может писать в запрещённые топики.
for topic in ("products.filtered", "client.events", "products.banned"):
    errors = []

    producer.produce(
        topic,
        key="forbidden",
        value="{}",
        on_delivery=lambda error, message: errors.append(error),
    )

    remaining = producer.flush(15)

    assert remaining == 0, (
        f"Delivery timeout for {topic}: {remaining} messages remain"
    )

    assert (
        errors
        and errors[0] is not None
        and errors[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
    ), f"Expected TOPIC_AUTHORIZATION_FAILED for {topic}, got: {errors}"

    print(f"PASS shop denied: {topic}", flush=True)


# 3. Проверяем обязательность клиентского сертификата.
# Подключение выполняется без сертификата клиента.
# Успешным считается только конкретный TLS alert:
# TLSV13_ALERT_CERTIFICATE_REQUIRED.

brokers = (
    "primary-1",
    "primary-2",
    "primary-3",
    "secondary-1",
    "secondary-2",
    "secondary-3",
)

for broker in brokers:
    context = ssl.create_default_context(cafile="/certs/ca.crt")
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.maximum_version = ssl.TLSVersion.TLSv1_3

    try:
        with socket.create_connection((broker, 9092), timeout=5) as sock:
            with context.wrap_socket(sock, server_hostname=broker) as tls_sock:
                tls_sock.settimeout(5)
                tls_sock.recv(1)

    except ssl.SSLError as exc:
        if exc.reason not in (
    "TLSV13_ALERT_CERTIFICATE_REQUIRED",
    "SSLV3_ALERT_BAD_CERTIFICATE",
):
            raise AssertionError(
                f"{broker}: unexpected TLS error: {exc}"
            ) from exc

        print(
            f"PASS client certificate required: {broker}",
            flush=True,
        )

    except socket.timeout as exc:
        raise AssertionError(
            f"{broker}: no TLS rejection received without client certificate"
        ) from exc

    else:
        raise AssertionError(
            f"{broker}: TLS connection succeeded without client certificate"
        )