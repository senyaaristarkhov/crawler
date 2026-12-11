# API

Модули лежат в `src/crawler/`, импорт по имени модуля (`from main import ...`):

| Модуль | Что в нём |
|---|---|
| `main` | `AdvancedCrawler`, `AsyncCrawler`, `HTMLParser`, командная строка |
| `config` | `CrawlerConfig`, `load_config`, `write_template`, `setup_logging` |
| `models` | ошибки (`CrawlerError`…), хранилища (`JSONStorage`, `CSVStorage`, `SQLiteStorage`, `MultiStorage`) |
| `utils` | `RetryStrategy`, `CircuitBreaker`, `RobotsParser`, `SitemapParser`, `RateLimiter`, очередь |
| `stats` | `CrawlerStats`, `ProgressBar`, `export_to_json`, `export_to_html` |

Скрипт вне `src/crawler` должен добавить эту папку в путь, как это делает
[demo.py](../demo.py).

## AdvancedCrawler

Краулер, собранный по файлу настроек. Наследует `AsyncCrawler`, поэтому всё
описанное ниже для `AsyncCrawler` работает и здесь.

```python
crawler = AdvancedCrawler.from_config("config.yaml")
await crawler.crawl()
stats = crawler.get_stats()
crawler.export_to_html_report("report.html")
await crawler.close()

# или с автоматическим close():
async with AdvancedCrawler.from_config("config.yaml") as crawler:
    await crawler.crawl()
```

| | |
|---|---|
| `AdvancedCrawler.from_config(source, configure_logging=True)` | `source`: путь к .yaml/.json, словарь или `CrawlerConfig`. Собирает все компоненты и настраивает логи. Если программа настраивает логи сама, передайте `configure_logging=False`. Плохие настройки → `ConfigError` |
| `AdvancedCrawler(config=None)` | то же без файла и без настройки логов |
| `await crawl(start_urls=None, **options)` | обход по настройкам; аргументы их перекрывают: `crawl(["https://a.com"], max_pages=10)`. В конце пишет отчёты из `output.report_html` и `report_json`, даже после ошибки. Возвращает `processed_urls` |
| `get_stats(top=10)` | статистика последнего обхода (см. [CrawlerStats](#crawlerstats)) плюс `storage`: сколько записей сохранено в каждый файл |
| `save_reports()` | записать отчёты из настроек ещё раз; возвращает список путей |
| `config` | настройки (`CrawlerConfig`) |

## AsyncCrawler

Сам краулер. Все параметры необязательны.

```python
crawler = AsyncCrawler(max_concurrent=5, respect_robots=True, storage=SQLiteStorage("pages.db"))
try:
    pages = await crawler.crawl(["https://quotes.toscrape.com/"], max_pages=50)
finally:
    await crawler.close()
```

### Параметры конструктора

| Параметр | По умолчанию | |
|---|---|---|
| `max_concurrent` | 10 | загрузок одновременно |
| `max_depth` | 3 | глубина от стартовых страниц |
| `max_per_domain` | 2 | загрузок одновременно с одного сайта |
| `requests_per_second`, `min_delay`, `jitter` | None, 0, 0 | паузы между запросами к одному сайту |
| `respect_robots` | False | соблюдать robots.txt и Crawl-delay |
| `user_agent` | `"AsyncCrawler/1.0"` | User-Agent |
| `rotate_user_agents`, `user_agents` | False, None | менять User-Agent по кругу |
| `retry_strategy` | `RetryStrategy()` | когда и как повторять |
| `total_timeout`, `connect_timeout`, `read_timeout` | 30, 5, 10 | секунд; None — без ограничения |
| `timeout_growth` | 1.5 | во сколько раз растут таймауты с каждым повтором |
| `circuit_breaker` | None | `CircuitBreaker(...)`, чтобы ставить сбоящий сайт на паузу |
| `storage` | None | куда сохранять страницы |
| `parse_workers` | 0 | процессов для разбора HTML. Если больше 0, обход должен запускаться под `if __name__ == "__main__":` |
| `keep_pages` | True | False — в `processed_urls` только url, title, status_code, depth, crawled_at |
| `proxies` | None | `["http://user:pass@host:3128", ...]`; несколько — по очереди |
| `headers` | None | дополнительные заголовки |
| `cookies` | None | `{"сайт": {"имя": "значение"}}` |
| `cookies_file` | None | JSON-файл сессии: читается в начале, пишется в `close()` |
| `use_cookies` | True | False — не принимать и не отправлять cookies |

Значение вне допустимого диапазона → `ValueError`.

### `await crawl(...)`

| Параметр | По умолчанию | |
|---|---|---|
| `start_urls` | — | стартовые адреса |
| `max_pages` | 100 | не больше стольких страниц |
| `same_domain_only` | False | только внутри стартовых сайтов |
| `include_patterns`, `exclude_patterns` | None | регулярные выражения для ссылок; `exclude_patterns=None` — встроенный список (pdf, картинки…), `[]` — без него |
| `progress_interval` | 1.0 | прогресс в stderr раз в столько секунд; None — без него |
| `use_sitemap` | False | добавить страницы из sitemap.xml |

Возвращает `processed_urls`. Один краулер можно запускать несколько раз:
каждый `crawl()` начинает статистику и списки страниц заново.

### Результаты после `crawl()`

| Атрибут | |
|---|---|
| `processed_urls` | `{url: страница}` успешных страниц |
| `failed_urls` | `{url: "тип: сообщение"}` |
| `error_details` | `{url: {type, message, status, attempts, depth, cause}}` |
| `blocked_urls` | `{url: User-Agent}` запрещённые robots.txt |
| `visited_urls` | все взятые в работу адреса |
| `stats` | `CrawlerStats` |

### Методы

| | |
|---|---|
| `get_crawl_stats()` | состояние обхода прямо сейчас: processed, failed, blocked, queued, in_progress, active_requests, pages_per_sec, retries, current_rps, storage… |
| `get_error_stats()` | ошибки по типам, повторы, успехи после повтора, сколько раз срабатывал circuit breaker |
| `get_report()` | всё вместе для отчёта: настройки, статистика, график по времени, ошибки, хранилища, sitemap |
| `export_to_json(filename)` | `get_report()` в JSON; возвращает путь |
| `export_to_html_report(filename)` | HTML-отчёт с графиками, без интернета и JS-библиотек |
| `await fetch_url(url, user_agent=None, timeout=None)` | скачать одну страницу: `(html, status_code, content_type)` |
| `await close()` | закрыть соединения, процессы разбора, дописать хранилище, сохранить cookies |

### Страница

Словарь из `processed_urls` (и `HTMLParser().parse(html, url)`):

| Ключ | |
|---|---|
| `url`, `title`, `text` | адрес, заголовок, текст страницы |
| `links` | абсолютные ссылки без дублей |
| `metadata` | `title`, `description`, `keywords` и другие `<meta>` |
| `images` | `{url: alt}` |
| `headings` | `{"h1": [...], ..., "h6": [...]}` |
| `tables` | таблицы: список строк, строка — список ячеек |
| `lists` | `{"ul": [[...]], "ol": [[...]]}` |
| `status_code`, `content_type`, `crawled_at`, `depth` | добавляет краулер |

В хранилища попадают поля `url, title, text, links, metadata, crawled_at,
status_code, content_type`.

## Хранилища (`models`)

```python
async with SQLiteStorage("pages.db") as storage:   # или storage.close() в конце
    await storage.save(page)
async for record in SQLiteStorage("pages.db").read():
    ...
rows = await SQLiteStorage("pages.db").query("SELECT url FROM pages WHERE status_code = ?", (200,))
```

| Класс | Параметры |
|---|---|
| `JSONStorage(path, indent=None)` | JSON Lines; с `indent` — массив с отступами |
| `CSVStorage(path, encoding="utf-8-sig", errors="strict", delimiter=",")` | CSV |
| `SQLiteStorage(path)` | таблица `pages`: url (уникальный), domain, title, text, links, metadata, crawled_at, status_code, content_type |
| `MultiStorage(*storages)` | пишет во все сразу |

Общие параметры: `batch_size=100`, `write_retries=3`, `retry_delay=0.5`.

Методы: `save(page)`, `save_many(pages)`, `flush()`, `close()`, `read()`,
`get_stats()` → `saved, failed, batches, write_errors, buffered`. Если пачку
так и не удалось записать, `save`/`flush` бросают `StorageError`; краулер
ловит его сам и идёт дальше. `config.storage_for(path)` выбирает класс по
расширению.

## CrawlerStats

`crawler.stats.get_stats(top=10)` возвращает:

| Ключ | |
|---|---|
| `total_pages`, `successful`, `failed`, `blocked`, `success_rate` | страницы |
| `requests`, `successful_requests`, `failed_requests` | все попытки загрузки, с повторами |
| `status_codes` | `{"200": 95, "404": 3}` |
| `errors_without_response` | `{"RequestTimeoutError": 2}` — попытки без ответа сервера |
| `pages_per_sec`, `requests_per_sec`, `avg_page_time` | скорость |
| `top_domains` | `[{domain, pages, successful, failed, blocked}]` |
| `started_at`, `finished_at`, `elapsed` | время |

`stats.timeline(buckets=20)` даёт число страниц по интервалам времени.

## Повторы и защита

```python
RetryStrategy(
    max_retries=3, backoff_factor=2.0, base_delay=1.0, max_delay=30.0,
    policies={ServerError: RetryPolicy(max_retries=1)},   # свои правила для типа ошибки
)
CircuitBreaker(failure_rate=0.5, window=10, min_requests=5, recovery_time=30.0)
```

Ошибки (`models`), которые получает `RetryStrategy`:

```
CrawlerError
├── TransientError        повторяется
│   ├── RateLimitError    429
│   ├── ServerError       500
│   └── RequestTimeoutError
├── PermanentError        4xx, не повторяется
├── NetworkError          сеть, DNS, прокси
└── ParseError
```

`classify_error(exception, url)` превращает ошибку aiohttp в одну из них.

## robots.txt и sitemap (`utils`)

```python
robots = RobotsParser("MyBot/1.0")
await robots.fetch_robots(url)               # скачать robots.txt сайта (кэшируется)
robots.can_fetch(url, "MyBot/1.0")           # True/False
robots.get_crawl_delay("MyBot/1.0", url)     # секунд или 0
robots.get_sitemaps(url)                     # строки Sitemap: из robots.txt

sitemaps = SitemapParser("MyBot/1.0")
urls = await sitemaps.fetch_sitemap("https://site.com/sitemap.xml")  # индексы раскрываются, .gz тоже
```

## Настройки (`config`)

| | |
|---|---|
| `load_config(path)` | файл → `CrawlerConfig`; ошибки → `ConfigError` с путём к настройке |
| `CrawlerConfig.from_dict(data)`, `.to_dict()` | словарь ↔ настройки |
| `config.set("crawl.max_pages", 10)` | изменить одну настройку с проверкой типа |
| `config.get("crawl.max_pages")` | прочитать одну настройку |
| `config.validate()` | проверить диапазоны, адреса, регулярные выражения, прокси, форматы файлов, уровни логов; `from_dict`/`load_config` и `AdvancedCrawler` вызывают сами, после `set()` — по желанию |
| `config.crawler_options()` | аргументы `AsyncCrawler(...)` |
| `config.crawl_kwargs()` | аргументы `crawl(...)` |
| `write_template(path)` | шаблон с комментариями (.yaml) или JSON со значениями по умолчанию |
| `setup_logging(config.logging)` | экран и файл с ротацией |

Все настройки описаны в [config.md](config.md).
