# NimbusDesk · ДЗ 3
### Баринов Михаил Алексеевич

## Что установить заранее

- Docker с Compose v2 (`docker compose`). На macOS необходимо запустить Docker Desktop.
- Python 3.12 (`python3`) и Make (`make`).
- Для локального профиля — [Ollama](https://ollama.com/download) и около 7 ГБ свободного места для весов.
- Для профиля OpenAI — API-ключ.

PostgreSQL и pgvector запускаются через Compose.

## Запуск

По умолчанию используется Ollama. `make up` запускает локальный сервер, скачивает недостающие модели в `.local/ollama` и проверяет доступ к модели из контейнера.

```sh
make up CONFIG=candidate
make health
make seed
make cli ARGS='ask routing-check "Можно загрузить 800 МиБ на Team?"'
```

Для OpenAI (`gpt-6.1-terra`) необходимо скопировать `.env.example` в `.env` и указать `PROVIDER=openai` и `OPENAI_API_KEY`. Для одного лишь прогона `make test` и `make gate` достаточно запустить контейнеры командой `make up PROVIDER=openai` без API-ключа.

`make up CONFIG=baseline` запускает контрольную версию. Адрес отдельного сервера Ollama задаётся через `OLLAMA_URL`. Для изоляции данных второго клона в его `.env` указываются отдельные `COMPOSE_PROJECT_NAME` и `NIMBUS_PORT`.

`make down` останавливает контейнеры и сервер Ollama, запущенный этим проектом. `make clean` также удаляет тома проекта с диалогами, памятью, индексом и обращениями.

## Что где лежит

- [`nimbus/`](nimbus/) — агент, API, поиск, память и CLI. [`config.json`](nimbus/config.json) задаёт baseline и candidate.
- [`compose.yaml`](compose.yaml), [`Dockerfile`](Dockerfile), [`requirements.txt`](requirements.txt) и [`uv.lock`](uv.lock) — окружение и зависимости.
- [`data/`](data/) — база знаний, начальные данные и сценарии. [`tests/`](tests/) и [`tools/`](tools/) — проверки и прогоны.
- [Отчёт](reports/REPORT.md) — методика, результаты и команды оценки. [Артефакты](reports/artifacts/) — попытки, нагрузка и трассы.
- [Демонстрация](reports/DEMO.md) — команды и ожидаемые эффекты.

## Пример ручной проверки

На вопрос о публичных ссылках на стартовом тарифе агент распознал Starter и сослался на актуальный документ `public_links@v2`.

![Ручная проверка: ответ о публичных ссылках на Starter с указанием источника](reports/artifacts/manual-starter-links.png)

## Сравнение Qwen3 и OpenAI

Обе серии запускались с конфигурацией `candidate` на 36 сценариях в двух повторах. Время измерялось по успешно завершённым сообщениям. TTFT — время до первого фрагмента ответа.

| Метрика | Qwen3 8B `qwen3:8b-q4_K_M` | OpenAI `gpt-6.1-terra` |
|---|---:|---:|
| Нужные источники в top-4 | **18/18** | 16/18 |
| Выбор инструментов | 30/32 | **32/32** |
| Структурные проверки | 68/72 | **70/72** |
| TTFT p50, с | 4,94 | **3,45** |
| Полная задержка p95, с | 12,35 | **5,64** |

Для повторения сравнения нужен запущенный `candidate` с `PROVIDER=openai`. Скрипт выполняет новый прогон OpenAI и сопоставляет его с сохранённым прогоном Qwen3. В профиле Qwen3 для эмбеддингов используется BGE-M3, в профиле OpenAI — `text-embedding-3-small`.

```sh
(
  set -e
  qwen_run="reports/artifacts/routing/candidate"
  openai_run=".local/openai-$(date +%Y%m%d-%H%M%S)"

  make seed
  python3 -m tools.run eval --config candidate --output "$openai_run"

  python3 - "$qwen_run" "$openai_run" <<'PY'
import json
import sys
from pathlib import Path

from tools.run import percentile, read

runs = [Path(arg) for arg in sys.argv[1:]]
models = [json.loads((run / "environment.json").read_text())["llm"]["model"] for run in runs]
summaries = [json.loads((run / "eval-summary.json").read_text()) for run in runs]

def row(label, values):
    print(f"{label:<28} {values[0]:>20} {values[1]:>20}")

row("Метрика", models)
for label, key in [
    ("Источники в top-4", "retrieval"),
    ("Выбор инструментов", "tools"),
    ("Структурные проверки", "structural"),
]:
    row(label, [f"{s[key]['passed']}/{s[key]['total']}" for s in summaries])

messages = [
    [
        step
        for attempt in read(run / "eval.jsonl")
        for step in attempt["steps"]
        if step["operation"] == "message" and step["status"] == "done"
    ]
    for run in runs
]
for label, key, quantile in [
    ("TTFT p50, с", "ttft_ms", .50),
    ("Полная задержка p95, с", "elapsed_ms", .95),
]:
    values = [percentile([step.get(key) for step in group], quantile) for group in messages]
    row(label, [f"{value / 1000:.2f}" if value is not None else "—" for value in values])
PY
)
```
