# Примеры использования

## Командная строка

```bash
cd src/crawler                      # или python src/crawler/main.py из корня
python main.py                      # список готовых команд
python main.py --help               # все параметры
```

| Задача | Команда |
|---|---|
| обойти сайт, до 100 страниц | `python main.py --urls https://quotes.toscrape.com` |
| 20 страниц в SQLite | `python main.py --urls https://quotes.toscrape.com --max-pages 20 --output pages.db` |
| вежливо | `python main.py --urls https://quotes.toscrape.com --respect-robots --rate-limit 2` |
| страницы из sitemap, без чужих сайтов | `python main.py --urls https://webscraper.io --sitemap --same-domain` |
| только раздел сайта | `python main.py --urls https://books.toscrape.com --include /catalogue/category/` |
| несколько форматов и отчёт | `python main.py --urls https://quotes.toscrape.com --output pages.jsonl --output pages.csv --report report.html` |
| через прокси, сессия между запусками | `python main.py --urls https://quotes.toscrape.com --proxy http://127.0.0.1:3128 --cookies-file cookies.json` |
| подробный лог в файл | `python main.py --urls https://quotes.toscrape.com --log-file crawler.log --log-file-level DEBUG` |
| большой быстрый обход | `python main.py --config big.yaml --concurrency 50 --parse-workers 2` |

**Через файл настроек:**
```bash
python main.py --init-config config.yaml      # шаблон, в нём описана каждая настройка
python main.py --config config.yaml
python main.py --config config.yaml --max-pages 10 --show-config   # что получится, без обхода
```

**Что печатается в конце:**
```
Done in 12.3 s: 50 pages processed, 49 successful, 1 failed, 0 blocked by robots.txt
JSONStorage pages.jsonl: 49 pages saved
SQLiteStorage pages.db: 49 pages saved
Report: report.html
```
Если файл не удалось записать (диск полон, файл занят), в его строке будет
`N NOT saved (see the log)`.

**Код выхода:**
- 0 — хотя бы одна страница загружена;
- 1 — ни одной;
- 2 — ошибка в параметрах или настройках;
- 130 — остановлено через Ctrl+C. Уже загруженное при этом сохранено.

## Python: по файлу настроек

```python
import asyncio
from main import AdvancedCrawler

async def main():
    async with AdvancedCrawler.from_config("config.yaml") as crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        print(f"Successful: {stats['successful']} of {stats['total_pages']}")
        crawler.export_to_html_report("report.html")

asyncio.run(main())
```

Полный пример — [demo.py](../demo.py) с [config.yaml](../config.yaml):
`python demo.py` (день 7), `python demo.py day3` … `day6` — демо прошлых дней.

Можно обойтись без файла:
```python
crawler = AdvancedCrawler.from_config({
    "start_urls": ["https://quotes.toscrape.com/"],
    "crawl": {"max_pages": 30},
    "output": {"files": ["pages.db"]},
}, configure_logging=False)
```

## Python: AsyncCrawler напрямую

```python
from main import AsyncCrawler
from models import JSONStorage, MultiStorage, SQLiteStorage
from utils import CircuitBreaker, RetryStrategy

async def main():
    crawler = AsyncCrawler(
        max_concurrent=5,
        respect_robots=True,
        requests_per_second=2,
        retry_strategy=RetryStrategy(max_retries=2),
        circuit_breaker=CircuitBreaker(),
        storage=MultiStorage(JSONStorage("pages.jsonl"), SQLiteStorage("pages.db")),
    )
    try:
        pages = await crawler.crawl(
            ["https://quotes.toscrape.com/"],
            max_pages=50,
            same_domain_only=True,
            exclude_patterns=[r"/login"],
        )
    finally:
        await crawler.close()

    for url, page in pages.items():
        print(page["title"], len(page["links"]))
    for url, error in crawler.failed_urls.items():
        print("не загрузилась:", url, error)
```

## Читать сохранённое

```python
async for page in JSONStorage("pages.jsonl").read():
    print(page["url"], page["title"])

db = SQLiteStorage("pages.db")
rows = await db.query(
    "SELECT domain, COUNT(*) AS pages FROM pages GROUP BY domain ORDER BY pages DESC"
)
```

## Один сайт со входом

Войдите в браузере и скопируйте cookie сессии (DevTools → Application →
Cookies). Затем укажите её в настройках:

```yaml
start_urls: [https://quotes.toscrape.com/]
session:
  cookies:
    quotes.toscrape.com: {session: "значение из браузера"}
  cookies_file: data/cookies.json   # сайт обновит cookie — следующий запуск возьмёт новую
```

## Замеры

```bash
python benchmarks/benchmark.py          # скорость, масштабируемость, память
python -m pytest -m perf                # то же как тесты
```

Результаты — в [performance.md](performance.md).
