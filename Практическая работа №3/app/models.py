import faust

# Основное сообщение между пользователями
class Message(faust.Record):
    message_id: str
    sender_id: str
    recipient_id: str
    text: str

# Событие блокировки или разблокировки пользователя
class BlockUserEvent(faust.Record):
    user_id: str
    blocked_user_id: str
    action: str

# Событие добавления или удаления запрещённого слова
class BannedWordEvent(faust.Record):
    word: str
    action: str