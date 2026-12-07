# AsyncCrawler

Асинхронный HTTP-клиент на `aiohttp`: параллельно загружает список веб-страниц
с ограничением числа одновременных запросов, обрабатывает ошибки и пишет лог.

## Требования

- Python **3.13+** (используются `asyncio.TaskGroup` и `asyncio.QueueShutDown`)
- Зависимости из `requirements.txt`: `aiohttp`, `aiofiles`

## Установка

```bash
pip install -r requirements.txt
```

## Запуск демонстрации

Из корня проекта:

```bash
python src/crawler/main.py
```

Демонстрация загружает 8 URL (рабочие страницы, медленные ответы, HTTP-ошибки,
несуществующий домен) два раза: параллельно (5 воркеров) и последовательно
(1 воркер). Затем выводит статус каждого запроса, общее время и ускорение.

Пример вывода (время зависит от сети):

```
=== Parallel (5 workers) ===
  OK      https://www.python.org (53203 chars)
  OK      https://httpbin.org/delay/2 (327 chars)
  FAILED  https://httpbin.org/status/404
  FAILED  https://this-domain-does-not-exist.invalid
  ...
Loaded 4/8 pages in 2.56 s

Parallel: 2.56 s, sequential: 4.62 s, speedup x1.8
```

Причина каждой неудачи (HTTP-код, таймаут, ошибка DNS и т.п.) видна в логе.

## Использование

```python
import asyncio

from main import AsyncCrawler


async def main():
    crawler = AsyncCrawler(max_concurrent=5)
    try:
        results = await crawler.fetch_urls([
            "https://example.com",
            "https://httpbin.org/delay/1",
        ])
    finally:
        await crawler.close()
    print(f"Загружено {len(results)} страниц")


asyncio.run(main())
```

### API

| Метод | Описание |
|---|---|
| `AsyncCrawler(max_concurrent=10)` | Создаёт краулер; `max_concurrent` — число одновременных загрузок |
| `await fetch_url(url) -> str` | Загружает одну страницу и возвращает её текст. При ошибке выбрасывает исключение |
| `await fetch_urls(urls) -> dict[str, str]` | Загружает список URL параллельно. Возвращает `{url: текст}` только для успешных загрузок; ошибки логируются и не прерывают обход |
| `await close()` | Закрывает HTTP-сессию. Вызывайте после работы, лучше в `finally` |

## Как это работает

- **Очередь и воркеры.** `fetch_urls` кладёт все URL в `asyncio.Queue` и
  запускает `max_concurrent` воркеров в `asyncio.TaskGroup`. Каждый воркер
  в цикле берёт URL из очереди и загружает его. Когда очередь обработана
  (`queue.join()`), она закрывается (`queue.shutdown()`), и воркеры завершаются.
- **Сессия.** Одна `aiohttp.ClientSession` на весь краулер. Создаётся при
  первом запросе, поэтому `fetch_url` можно вызывать и без `fetch_urls`.
- **Пул соединений.** `TCPConnector` переиспользует соединения к одному хосту
  и ограничивает их число: всего не больше `max_concurrent`, к одному хосту не больше 10.
- **Таймауты.** `connect` — 5 с на подключение, `sock_read` — 10 с
  максимальной паузы при чтении ответа, `total` — 30 с на весь запрос.
- **Ошибки.** Ответы со статусом 4xx/5xx превращаются в исключение через
  `raise_for_status()`. Воркер отдельно обрабатывает `ClientResponseError`
  (HTTP-ошибки), `TimeoutError` (таймауты) и `ClientError` (сетевые ошибки),
  а на всё непредвиденное пишет в лог traceback. Ошибка одного URL не
  останавливает остальные.
- **Логирование.** Модуль `logging`: начало загрузки и успешное завершение —
  уровень `INFO`, ошибки с URL и типом ошибки — `WARNING`.

## Структура проекта

```
src/crawler/main.py   — класс AsyncCrawler и демонстрация
tests/                — тесты (пока не написаны)
docs/                 — документация
requirements.txt      — зависимости
```
