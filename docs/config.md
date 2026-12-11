# Руководство по настройке

Краулер настраивается файлом YAML или JSON, параметрами командной строки
или аргументами в коде. Все три способа задают одни и те же настройки.

```bash
python src/crawler/main.py --init-config config.yaml   # шаблон с описанием каждой настройки
python src/crawler/main.py --config config.yaml        # обход по нему
python src/crawler/main.py --config config.yaml --max-pages 10 --show-config   # проверить, не запуская
```

## Откуда берутся значения

От слабого к сильному:

1. значения по умолчанию;
2. файл `--config`;
3. параметры командной строки.

`--config c.yaml --max-pages 10` возьмёт всё из файла, кроме `max_pages`.
`--show-config` печатает итоговые настройки и выходит.

## Формат файла

Формат определяется по расширению: `.yaml`, `.yml` или `.json`. Основной
формат — YAML, в нём можно писать комментарии. Любая настройка
необязательна: чего нет в файле, берётся по умолчанию. Минимальный файл:

```yaml
start_urls: [https://quotes.toscrape.com/]
```

Ошибки не проходят молча. Опечатка, лишний ключ, неверный тип, значение
вне допустимого диапазона, сломанное регулярное выражение или адрес без
`https://` останавливают запуск с сообщением, где и что не так:

```
Error in settings: config.yaml: crawl: unknown setting 'max_pgaes', did you mean 'max_pages'?
Error in settings: config.yaml: crawl.max_pages: must be a whole number, not 'ten'
Error in settings: config.yaml: crawl.max_pages: must be at least 1, not 0
Error in settings: filters.include: '[a-' is not a valid regular expression: unterminated character set at position 0
```

Те же проверки проходят параметры командной строки: `--show-config` тоже
сначала проверяет итоговые настройки.

Код выхода в этом случае — 2.

## Все настройки

В скобках — параметр командной строки, если он есть.

### `start_urls`

Список стартовых адресов (`--urls`). Без них обход не запустится.

### `crawl` — что и сколько обходить

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `max_pages` | 100 | не больше стольких страниц (`--max-pages`); запрещённые robots.txt не считаются |
| `max_depth` | 3 | кликов от стартовой страницы, 0 — только стартовые (`--max-depth`) |
| `max_concurrent` | 10 | загрузок одновременно, все сайты вместе (`--concurrency`) |
| `max_per_domain` | 2 | загрузок одновременно с одного сайта |
| `same_domain_only` | false | ходить только внутри стартовых сайтов (`--same-domain`) |
| `use_sitemap` | false | добавить страницы из sitemap.xml стартовых сайтов (`--sitemap`) |
| `progress_interval` | 1.0 | секунд между строками прогресса; null — без прогресса (`--quiet`) |
| `parse_workers` | 0 | процессов для разбора HTML, см. [performance.md](performance.md) (`--parse-workers`) |

### `politeness` — вежливость

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `respect_robots` | false | соблюдать robots.txt и его Crawl-delay (`--respect-robots`) |
| `rate_limit` | null | запросов в секунду к одному сайту; null — без ограничения (`--rate-limit`) |
| `min_delay` | 0.0 | не меньше стольких секунд между запросами к одному сайту |
| `jitter` | 0.0 | плюс случайная пауза 0..jitter секунд |
| `user_agent` | AsyncCrawler/1.0 | заголовок User-Agent (`--user-agent`) |
| `rotate_user_agents` | false | менять User-Agent по кругу |
| `user_agents` | null | список для ротации; null — встроенный |

### `filters` — какие ссылки брать

Регулярные выражения ищутся в любом месте ссылки, без учёта регистра.
Стартовые адреса фильтры не проверяют.

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `include` | [] | если не пуст, ссылка должна подходить хотя бы под одно (`--include`) |
| `exclude` | null | пропускать подходящие (`--exclude`); null — встроенный список: pdf, картинки, архивы; [] — ничего не пропускать |

`exclude` важнее `include`.

### `retry` — повторы временных ошибок

Повторяются 503, 429, 500, таймауты и ошибки сети. Ответы 404, 403 и
другие 4xx не повторяются.

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `max_retries` | 3 | повторов на страницу |
| `backoff_factor` | 2.0 | во сколько раз растёт пауза: 1, 2, 4… с |
| `base_delay` | 1.0 | первая пауза, секунд |
| `max_delay` | 30.0 | пауза не больше этого |

Для отдельных типов ошибок действуют свои правила: например, 500
повторяется один раз, а 429 — с паузами от 5 с или по `Retry-After`. Они
описаны в README и задаются в коде через `RetryStrategy(policies=...)`.

### `timeouts` — секунды; null — без ограничения

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `total` | 30.0 | вся загрузка (`--timeout`) |
| `connect` | 5.0 | установка соединения |
| `read` | 10.0 | пауза между частями ответа |
| `growth` | 1.5 | каждый повтор получает в 1,5 раза больше времени |

### `circuit_breaker` — пауза для сбоящего сайта

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `enabled` | false | включить |
| `failure_rate` | 0.5 | доля неудач среди последних `window` запросов |
| `window` | 10 | сколько последних запросов смотреть |
| `min_requests` | 5 | раньше стольких запросов не решать |
| `recovery_time` | 30.0 | секунд до пробного запроса |

### `output` — результаты

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `files` | [] | файлы для страниц, формат по расширению (`--output`) |
| `batch_size` | 100 | страниц в одной записи на диск |
| `keep_pages` | true | хранить страницы целиком в `crawler.processed_urls`; false — только url, title, status_code, depth, crawled_at |
| `report_html` | null | HTML-отчёт с графиками (`--report`) |
| `report_json` | null | та же статистика в JSON (`--stats`) |

Форматы файлов:

| Расширение | Формат |
|---|---|
| `.jsonl` | JSON Lines: одна страница на строку |
| `.json` | JSON-массив с отступами (валиден после окончания обхода) |
| `.csv` | CSV в utf-8 с BOM (открывается в Excel); списки — JSON в ячейке |
| `.db`, `.sqlite` | SQLite, таблица `pages`; повторный обход обновляет строку |

Командная строка всегда работает с `keep_pages: false`: страницы ей нужны
только в файлах.

### `session` — прокси, заголовки, cookies

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `proxies` | [] | HTTP(S)-прокси `http://[логин:пароль@]хост:порт` (`--proxy`) |
| `headers` | {} | дополнительные заголовки (`--header "Имя: значение"`) |
| `cookies` | {} | cookies по сайтам, отправляются с первого запроса |
| `cookies_file` | null | JSON-файл с cookies сессии (`--cookies-file`) |
| `use_cookies` | true | принимать и отправлять cookies, как браузер (`--no-cookies`) |

- **Прокси.** Если он один, через него идут все запросы, включая
  robots.txt и sitemap. Если их несколько, загрузки страниц берут их по
  очереди, и повтор после ошибки идёт через следующий. SOCKS не
  поддерживается. Адреса прокси в отчёт не попадают: там могут быть пароли.
- **cookies** задаются по сайтам. Например, сессию после входа на сайт
  можно скопировать из браузера:
  ```yaml
  session:
    cookies:
      quotes.toscrape.com: {session: "eyJjc3JmX3Rva2VuIjoi..."}
  ```
- **cookies_file.** Файл читается перед первым запросом (если он есть) и
  записывается в конце обхода. Следующий запуск продолжает ту же сессию.
  В файле могут быть токены входа: не публикуйте его.

### `logging` — логи

| Настройка | По умолчанию | Что делает |
|---|---|---|
| `level` | INFO | что писать в файл (`--log-file-level`) |
| `console_level` | WARNING | что печатать на экран (`--log-level`) |
| `file` | null | файл лога (`--log-file`) |
| `max_size_mb` | 10 | при таком размере файл становится `.1` и начинается новый; 0 — никогда |
| `backup_count` | 3 | сколько старых файлов хранить |

Уровни:
- `DEBUG` — каждая попытка загрузки;
- `INFO` — каждая готовая страница, начало и конец обхода;
- `WARNING` — ошибки страниц;
- `ERROR` — сбои самого краулера.

## Примеры файлов

**Вежливый обход одного сайта:**
```yaml
start_urls: [https://quotes.toscrape.com/]
crawl: {max_pages: 500, same_domain_only: true}
politeness: {respect_robots: true, rate_limit: 1, jitter: 0.5}
output: {files: [data/pages.db], report_html: data/report.html}
```

**Большой обход многих сайтов:**
```yaml
start_urls: [https://a.com/, https://b.com/, https://c.com/]
crawl: {max_pages: 50000, max_concurrent: 50, parse_workers: 2}
politeness: {respect_robots: true}
circuit_breaker: {enabled: true}
output: {files: [data/pages.jsonl], keep_pages: false}
logging: {file: data/crawler.log}
```

**Через прокси, с сессией между запусками:**
```yaml
start_urls: [https://quotes.toscrape.com/]
session:
  proxies: [http://user:password@proxy1:3128, http://user:password@proxy2:3128]
  headers: {Accept-Language: ru}
  cookies_file: data/cookies.json
```

Те же настройки в JSON — тот же объект:
`{"start_urls": ["https://quotes.toscrape.com/"], "crawl": {"max_pages": 50}}`.
