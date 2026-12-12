from app.core import app
from app.topics import banned_words_topic
from app.tables import banned_words_table

# Обработка событий добавления и удаления запрещённых слов
@app.agent(banned_words_topic)
async def manage_banned_words(events):
    async for event in events:

        word = event.word.strip().lower()
        action = event.action.lower()

        if not word:
            continue

        if action == "add":
            banned_words_table[word] = True

        elif action == "remove":
            banned_words_table[word] = False

        else:
            print(f"Неизвестное действие: {action}")
            continue

        print(f"Список запрещённых слов обновлён: {word} - {action}")