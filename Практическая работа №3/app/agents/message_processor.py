import re
from app.core import app
from app.topics import messages_topic, filtered_messages_topic
from app.tables import blocked_users_table, banned_words_table
from app.models import Message

# Основной обработчик входящих сообщений
@app.agent(messages_topic)
async def process_messages(messages):
    async for message in messages:

        # Получаем список заблокированных пользователей получателя
        blocked_users = blocked_users_table[message.recipient_id]

        # Проверяем, не заблокирован ли отправитель
        if message.sender_id in blocked_users:
            print(
                f"Сообщение {message.message_id} отклонено: "
                f"{message.sender_id} заблокирован пользователем "
                f"{message.recipient_id}"
            )
            continue

        # Получаем активные запрещённые слова
        banned_words = [
            word
            for word, is_banned in banned_words_table.items()
            if is_banned
        ]

        # Выполняем цензуру текста
        censored_text = message.text

        for word in banned_words:
            pattern = rf"(?<!\w){re.escape(word)}(?!\w)"

            censored_text = re.sub(
                pattern,
                lambda match: "*" * len(match.group()),
                censored_text,
                flags=re.IGNORECASE,
            )

        # Создаём новое сообщение с обработанным текстом
        processed_message = Message(
            message_id=message.message_id,
            sender_id=message.sender_id,
            recipient_id=message.recipient_id,
            text=censored_text,
        )

        # Отправляем результат в выходной Kafka-топик
        await filtered_messages_topic.send(
            key=message.recipient_id,
            value=processed_message,
        )

        print(
            f"Сообщение {message.message_id} обработано "
            f"и отправлено получателю {message.recipient_id}"
        )