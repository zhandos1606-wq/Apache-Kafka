from app.core import app
from app.topics import blocked_users_topic
from app.tables import blocked_users_table

# Обработка событий блокировки и разблокировки пользователей
@app.agent(blocked_users_topic)
async def manage_blocked_users(events):
    async for event in events:

        user_id = event.user_id
        blocked_user_id = event.blocked_user_id
        action = event.action.lower()

        # Получаем текущий список заблокированных пользователей
        blocked_users = list(blocked_users_table[user_id])

        if action == "block":
            if blocked_user_id not in blocked_users:
                blocked_users.append(blocked_user_id)

        elif action == "unblock":
            if blocked_user_id in blocked_users:
                blocked_users.remove(blocked_user_id)

        else:
            print(f"Неизвестное действие: {action}")
            continue

        # Сохраняем обновлённый список в Table
        blocked_users_table[user_id] = blocked_users

        print(
            f"Пользователь {user_id}: "
            f"список блокировок обновлён - {blocked_users}"
        )