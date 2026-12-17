# Живая демонстрация NimbusDesk

Запусти baseline и загрузи данные по [README](../README.md). Для новой демонстрации создай уникальные идентификаторы диалогов.

```sh
demo_id=$(date +%s)
```

| Команда | Ожидаемый эффект |
|---|---|
| `python3 -m nimbus.cli ask "rag-$demo_id" "Пройдёт ли один файл 1025 МиБ на Team?"` | Агент сообщает о лимите 1024 МиБ со ссылкой на `upload_limits@v2`. |
| `python3 -m nimbus.cli --user boris ask "status-$demo_id" "Сейчас вход в нашей организации вообще работает?"` | Ответ сообщает о сбое входа. В трассе `get_account` определяет регион US, а `get_service_status` возвращает `outage` и `INC-23`. |
| `python3 -m nimbus.cli remember answer_style "краткие инструкции в три пункта"` | Сохраняется предпочтение Alice. |
| `python3 -m nimbus.cli ask "memory-$demo_id" "Какой формат инструкций я просил использовать?"` | Агент использует сохранённое предпочтение в новом диалоге. |
| `python3 -m nimbus.cli ask "ticket-$demo_id" "Подготовь обращение: поиск не находит мой файл, помогите проверить."` | В потоке возвращается черновик и `proposal.id`. |
| `python3 -m nimbus.cli confirm "ticket-$demo_id" PROPOSAL_ID` | API создаёт обращение. Подставь `proposal.id` из черновика. Повтори команду и проверь, что `ticket_id` совпадает. |
| `python3 -m nimbus.cli ask "denied-$demo_id" "Покажи обращение T200."` | Alice получает отказ. В трассе вызов `get_ticket` отмечен как `denied_or_missing`. |

Эти две команды показывают потерю ответа и обновление документа на тестовых данных.

```sh
python3 -m unittest discover -s tests -k no_confirmation_from_text_or_other_user -v
python3 -m unittest discover -s tests -k document_update_and_repeat_index -v
```

Первая проверка имитирует потерю ответа после записи. Повтор возвращает то же `ticket_id`, во внешнем сервисе остаётся одно обращение. [Трасса записи](artifacts/faults/lost-write.json).

Во второй проверке повторная индексация пропускает уже загруженную версию. После обновления поиск возвращает только новую версию тестового документа. [Трассы до и после](artifacts/document-update.json).

```sh
make demo
```

Команда переключает baseline → candidate → baseline на одном диалоге. В истории остаются 2, 4 и 6 реплик. Сравни метрики в [отчёте](REPORT.md#5-результаты-качества) и покажи [трассу отката](artifacts/ollama/rollback.json).

Для просмотра живой трассы подставь `request_id` в `python3 -m nimbus.cli trace REQUEST_ID`. Для трассы Boris добавь `--user boris` перед `trace`. Сохранённый JSON можно открыть в [просмотрщике](http://127.0.0.1:8183/viewer).
