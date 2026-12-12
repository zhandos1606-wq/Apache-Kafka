from app.core import app
from app.models import Message, BlockUserEvent, BannedWordEvent

# Топик для входящих сообщений
messages_topic = app.topic(
    "messages",
    key_type=str,
    value_type=Message,
    partitions=None,
)

# Топик для обработанных сообщений
filtered_messages_topic = app.topic(
    "filtered_messages",
    key_type=str,
    value_type=Message,
    partitions=None,
)

# Топик для блокировки и разблокировки пользователей
blocked_users_topic = app.topic(
    "blocked_users",
    key_type=str,
    value_type=BlockUserEvent,
    partitions=None,
)

# Топик для динамического обновления запрещённых слов
banned_words_topic = app.topic(
    "banned_words",
    key_type=str,
    value_type=BannedWordEvent,
    partitions=None,
)