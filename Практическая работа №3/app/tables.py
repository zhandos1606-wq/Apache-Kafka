from app.core import app

# Таблица заблокированных пользователей (ключ - ID пользователя, значение - список заблокированных)
blocked_users_table = app.Table(
    "blocked_users_state",
    default=list,
    key_type=str,
    partitions=3,
    options={"driver": "rocksdict"},
)

# Таблица запрещённых слов (ключ - слово, значение - статус (True or False)
banned_words_table = app.GlobalTable(
    "banned_words_state",
    default=bool,
    key_type=str,
    partitions=3,
    options={"driver": "rocksdict"},
)