import os
import faust

# Создание и настройка Faust-приложения
app = faust.App(
    "messenger-app",
    broker=os.getenv("KAFKA_BROKER"),
    store="rocksdb://",
    datadir="/app/data",
)