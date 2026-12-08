# AsyncCrawler

Асинхронный веб-краулер на `aiohttp` и `BeautifulSoup`. Он параллельно
загружает страницы с ограничением числа одновременных запросов, разбирает
HTML и извлекает структурированные данные: заголовок, текст, ссылки,
метаданные, изображения, заголовки разделов, таблицы и списки. Ошибки сети и
парсинга обрабатываются и логируются, обход при этом не прерывается.

- **День 1:** асинхронная загрузка (`AsyncCrawler`)
- **День 2:** парсинг HTML и извлечение данных (`HTMLParser`)

## Требования

- Python **3.13+** (используются `asyncio.TaskGroup` и `asyncio.QueueShutDown`)
- Зависимости из `requirements.txt`: `aiohttp`, `aiofiles`, `beautifulsoup4`,
  `lxml`, `pytest`

## Установка

```bash
pip install -r requirements.txt
```

## Запуск

Из корня проекта:

```bash
python src/crawler/main.py
```

По умолчанию запускается демонстрация второго дня. Она параллельно загружает
и парсит 6 страниц, для каждой выводит сводку и в конце показывает общую
статистику. Среди страниц есть ошибочная (HTTP 404), чтобы было видно, что
ошибки не ломают программу.

Пример вывода (числа зависят от текущего содержимого сайтов):

```
{
    "url": "https://quotes.toscrape.com/",
    "title": "Quotes to Scrape",
    "text_length": 1664,
    "links_count": 49,
    "links": [
        "https://quotes.toscrape.com/",
        "https://quotes.toscrape.com/login",
        "..."
    ],
    "images_count": 0,
    "headings": {
        "h1": ["Quotes to Scrape"],
        "h2": ["Top Ten tags"],
        "h3": []
    }
}

=== Statistics ===
Parsed:      4/6 pages
Failed:      https://example.com
Failed:      https://httpbin.org/status/404
Links:       234
Images:      2
Text length: 15236 chars
Avg text:    3809 chars per page
Time:        0.92 s
```

Длинные списки ссылок и заголовков в сводке обрезаются до 5 элементов, а
счётчики (`links_count` и т.п.) показывают полное число. Причина каждой
неудачи видна в логе.

Демонстрация первого дня загружает 9 URL (рабочие страницы, медленные ответы,
HTTP-ошибки, несуществующий домен, таймаут) параллельно и последовательно и
сравнивает время. Она лежит в функции `fetch_demo()`: чтобы её запустить,
замените в последней строке `main.py` вызов `asyncio.run(main())` на
`asyncio.run(fetch_demo())`.

## Тесты

```bash
python -m pytest
```

40 тестов, работают без сети: HTML задаётся строками, а загрузка в
`fetch_and_parse` подменяется заглушкой. Проверяются:

- парсинг валидного HTML (все поля результата);
- обработка битого HTML: незакрытые теги, неправильная вложенность, пустой ввод,
  не-HTML, мусор в атрибутах, частичный результат при ошибке одного шага;
- извлечение ссылок: фильтрация, удаление якорей и дубликатов, внутренние и
  внешние ссылки;
- конвертация относительных URL в абсолютные.

## Использование

```python
import asyncio

from main import AsyncCrawler


async def main():
    crawler = AsyncCrawler(max_concurrent=5)
    try:
        page = await crawler.fetch_and_parse("https://quotes.toscrape.com/")
    finally:
        await crawler.close()

    print(page["title"])
    print(len(page["links"]), "ссылок")
    print(page["metadata"]["description"])


asyncio.run(main())
```

`fetch_and_parse` выбрасывает исключение, если страницу не удалось загрузить
(HTTP-ошибка, таймаут, сеть). Ошибки самого парсинга исключений не вызывают:
они логируются, а в результат попадает то, что удалось извлечь.

## API

### `AsyncCrawler`

| Метод | Описание |
|---|---|
| `AsyncCrawler(max_concurrent=10)` | Создаёт краулер; `max_concurrent` — число одновременных загрузок |
| `await fetch_url(url) -> str` | Загружает одну страницу и возвращает её HTML. При ошибке выбрасывает исключение |
| `await fetch_urls(urls) -> dict[str, str]` | Загружает список URL параллельно. Возвращает `{url: html}` только для успешных загрузок; ошибки логируются и не прерывают обход |
| `await fetch_and_parse(url) -> dict` | Загружает страницу и разбирает её через `HTMLParser` |
| `await close()` | Закрывает HTTP-сессию. Вызывайте после работы, лучше в `finally` |

### `HTMLParser`

| Метод | Описание |
|---|---|
| `await parse_html(html, url) -> dict` | Разбирает страницу целиком (поля результата перечислены ниже) |
| `extract_links(soup, base_url, internal_only=False) -> list[str]` | Абсолютные URL всех ссылок; с `internal_only=True` только ссылки на тот же домен |
| `extract_text(soup, selector=None) -> str` | Текст из `<body>` или из элемента по CSS-селектору |
| `extract_title(soup) -> str` | Содержимое `<title>` |
| `extract_metadata(soup) -> dict` | `title`, `description`, `keywords` и остальные `<meta>` |
| `extract_images(soup, base_url) -> dict[str, str]` | `{абсолютный src: alt}` |
| `extract_headings(soup) -> dict[str, list[str]]` | Заголовки `h1`–`h6` по уровням |
| `extract_tables(soup) -> list` | Таблицы как списки строк, строки как списки ячеек |
| `extract_lists(soup) -> dict` | Пункты списков: `{"ul": [...], "ol": [...]}` |

Результат `parse_html` и `fetch_and_parse`:

```python
{
    "url": str,                       # исходный URL
    "title": str,                     # заголовок страницы
    "text": str,                      # основной текст (из <body>)
    "links": list[str],               # абсолютные URL ссылок
    "metadata": dict,                 # title, description, keywords, ...
    "images": dict[str, str],         # {src: alt}
    "headings": dict[str, list[str]], # {"h1": [...], ..., "h6": [...]}
    "tables": list,                   # [[[ячейка, ...], ...], ...]
    "lists": dict,                    # {"ul": [[...]], "ol": [[...]]}
}
```

## Как это работает

### Загрузка (день 1)

- **Очередь и воркеры.** `fetch_urls` кладёт все URL в `asyncio.Queue` и
  запускает `max_concurrent` воркеров в `asyncio.TaskGroup`. Каждый воркер
  в цикле берёт URL из очереди и загружает его. Когда очередь обработана
  (`queue.join()`), она закрывается (`queue.shutdown()`), и воркеры завершаются.
- **Сессия.** Одна `aiohttp.ClientSession` на весь краулер. Создаётся при
  первом запросе, поэтому `fetch_url` и `fetch_and_parse` можно вызывать без
  `fetch_urls`.
- **Пул соединений.** `TCPConnector` переиспользует соединения к одному хосту
  и ограничивает их число: всего не больше `max_concurrent`, к одному хосту не
  больше 10.
- **Таймауты.** `connect` — 5 с на подключение, `sock_read` — 10 с
  максимальной паузы при чтении ответа, `total` — 30 с на весь запрос.
- **Ошибки.** Ответы со статусом 4xx/5xx превращаются в исключение через
  `raise_for_status()`. Воркер отдельно обрабатывает `ClientResponseError`
  (HTTP-ошибки), `TimeoutError` (таймауты) и `ClientError` (сетевые ошибки),
  а на всё непредвиденное пишет в лог traceback.

### Парсинг (день 2)

- **Разбор.** HTML разбирается `BeautifulSoup` с парсером `lxml`, который сам
  исправляет большинство ошибок разметки: незакрытые теги, неправильную
  вложенность, отсутствие `<html>` и `<body>`.
- **Ссылки.** Каждый `href` переводится в абсолютный URL через `urljoin` и
  проверяется: отбрасываются якоря, `mailto:`, `tel:`, `javascript:`, адреса
  без домена и адреса с символами сломанной разметки. Якорь (`#...`)
  отрезается, повторы убираются, порядок сохраняется.
- **Текст.** Текст берётся из `<body>` (без `<title>`, скриптов и стилей),
  все пробельные символы, включая неразрывные пробелы, сжимаются до одного
  пробела.
- **Частичные результаты.** Каждый шаг извлечения выполняется отдельно через
  `_safe_extract`. Если шаг падает, в лог пишется предупреждение с URL и
  ошибкой, а поле получает пустое значение того же типа. Остальные поля
  извлекаются как обычно.
- **Пустой ввод.** Пустая строка или `None` вместо HTML дают пустой результат
  той же структуры и предупреждение в логе.

### Логирование

Модуль `logging`: начало загрузки и успешное завершение — уровень `INFO`,
ошибки загрузки и парсинга с URL и типом ошибки — `WARNING`.

## Структура проекта

```
src/crawler/main.py   — AsyncCrawler, HTMLParser и демонстрации
tests/test_main.py    — тесты (pytest)
pyproject.toml        — настройки pytest
requirements.txt      — зависимости
```
