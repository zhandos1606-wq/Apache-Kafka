# Собственные доказательства запуска в Yandex Cloud

Сохраните сюда только результаты фактического запуска вашего облачного стенда.

Чек-лист для сдачи:

- [ ] Скриншот консоли Yandex Cloud: кластер в статусе Alive/Running, три брокера.
- [ ] Скриншот или вывод характеристик брокеров: класс, CPU, RAM и диск.
- [ ] Вывод `curl http://localhost:8081/subjects`.
- [ ] Вывод `curl -X GET http://localhost:8081/subjects/orders-value/versions`.
- [ ] Вывод `kafka-topics.sh --describe --topic orders` с 3 партициями, RF=3 и ISR.
- [ ] Логи продюсера и консьюмера после фактической отправки и чтения сообщений.
- [ ] Вывод `kafka-console-consumer.sh`.
- [ ] Логи контейнеров Schema Registry и Hadoop, `hdfs dfs -ls`, `hdfs dfs -cat` и `hdfs fsck`.
- [ ] Скриншот запущенных сервисов на ВМ.

Скрипт `bash scripts/verify.sh cloud` сохраняет текстовые результаты. Скриншоты
консоли Yandex Cloud и терминала снимайте отдельно после успешного запуска.
