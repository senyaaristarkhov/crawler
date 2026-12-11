"""Demos of the crawler, one per course day. Needs the internet.

    python demo.py            # day 7: the whole crawler from config.yaml
    python demo.py day3       # an earlier day: day3, day4, day5, day6

Results go to data/.
"""

import asyncio
import json
import logging
import os
import sys
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlparse

import aiofiles

ROOT = Path(__file__).parent
sys.path.insert(0, str(ROOT / "src" / "crawler"))

# After the path is set: the crawler's modules live in src/crawler.
from main import AdvancedCrawler, AsyncCrawler  # noqa: E402
from models import (  # noqa: E402
    CrawlerError,
    CSVStorage,
    JSONStorage,
    MultiStorage,
    NetworkError,
    RateLimitError,
    ServerError,
    SQLiteStorage,
    TransientError,
)
from stats import json_default  # noqa: E402
from utils import CircuitBreaker, RetryPolicy, RetryStrategy  # noqa: E402


async def demo_day7():
    """The whole crawler from one settings file (config.yaml)."""
    crawler = AdvancedCrawler.from_config("config.yaml")
    print(f"Crawling {', '.join(crawler.config.start_urls)} with config.yaml\n")

    await crawler.crawl()

    stats = crawler.get_stats()
    print(f"\nProcessed: {stats['total_pages']} pages")
    print(f"Successful: {stats['successful']}")
    print(f"Failed: {stats['failed']}")
    print(f"Blocked by robots.txt: {stats['blocked']}")
    print(f"Speed: {stats['pages_per_sec']:.1f} pages/s in {stats['elapsed']:.1f} s")
    codes = ", ".join(f"{code}: {n}" for code, n in stats["status_codes"].items())
    print(f"Status codes: {codes}")
    print("Top sites:")
    for domain in stats["top_domains"][:5]:
        print(f"  {domain['domain']}: {domain['pages']}")

    report = crawler.export_to_html_report("data/report.html")
    await crawler.close()

    for name, storage in (stats["storage"] or {}).items():
        print(f"{name}: {storage['saved']} saved")
    print(f"Report: {report.as_posix()}")
    print(f"Statistics: {crawler.config.output.report_json}")
    print(f"Log: {crawler.config.logging.file}")


def format_seconds(seconds: float | None) -> str:
    return "-" if seconds is None else f"{seconds:.2f} s"


CRAWL_DEMO_START_URLS = [
    "https://quotes.toscrape.com/",
    "https://books.toscrape.com/",
]
RESULTS_DIR = ROOT / "data"


async def save_results(path: Path, data: dict) -> None:
    """Write data as pretty JSON without blocking the event loop."""
    path.parent.mkdir(parents=True, exist_ok=True)
    async with aiofiles.open(path, "w", encoding="utf-8") as f:
        await f.write(
            json.dumps(data, ensure_ascii=False, indent=2, default=json_default)
        )


async def demo_day3():
    """Day 3 demo: crawl sites with a depth limit, live progress, saving."""
    logging.basicConfig(
        level=logging.WARNING,  # INFO lines would drown the progress output
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    crawler = AsyncCrawler(max_concurrent=10, max_depth=2)
    print(f"Start URLs: {', '.join(CRAWL_DEMO_START_URLS)}")
    print(f"max_depth={crawler.max_depth}, max_pages=50, same_domain_only\n")
    try:
        results = await crawler.crawl(
            start_urls=CRAWL_DEMO_START_URLS,
            max_pages=50,
            same_domain_only=True,
        )
    finally:
        await crawler.close()
    stats = crawler.get_crawl_stats()

    path = RESULTS_DIR / f"crawl_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": CRAWL_DEMO_START_URLS,
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": 50,
                "same_domain_only": True,
            },
            "stats": stats,
            "pages": results,
            "failed": crawler.failed_urls,
            "visited": sorted(crawler.visited_urls),
        },
    )

    by_depth = Counter(page["depth"] for page in results.values())
    by_domain = Counter(urlparse(url).netloc for url in results)
    print("\n=== Crawl summary ===")
    print(f"Processed:   {len(results)} pages")
    print(f"Failed:      {len(crawler.failed_urls)}")
    for url, error in crawler.failed_urls.items():
        print(f"  {url}: {error}")
    print(f"By depth:    {dict(sorted(by_depth.items()))}")
    print(f"By site:     {dict(by_domain)}")
    print(f"Links found: {sum(len(p['links']) for p in results.values())}")
    print(
        f"Time:        {stats['elapsed']:.1f} s, "
        f"{stats['pages_per_sec']:.1f} pages/s"
    )
    print(f"Saved to:    {path}")


# --- Day 4: politeness demo ------------------------------------------------

# Its robots.txt forbids /lessons/ and /faq/, and the home page links there.
POLITE_DEMO_START_URL = "https://www.scrapethissite.com/"
POLITE_DEMO_MAX_PAGES = 20


async def demo_day4():
    """Day 4 demo: robots.txt, rate limiting and delay statistics."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        requests_per_second=2.0,  # 2 requests per second
        respect_robots=True,
        min_delay=0.5,  # at least 0.5 s between requests
        user_agent="MyBot/1.0",
    )
    expected = max(1 / 2.0, 0.5)
    print(f"Start URL: {POLITE_DEMO_START_URL}")
    print(
        f"User-Agent: {crawler.user_agent}, 2 req/s, min_delay 0.5 s, "
        f"max_pages={POLITE_DEMO_MAX_PAGES}\n"
    )
    try:
        results = await crawler.crawl(
            start_urls=[POLITE_DEMO_START_URL],
            max_pages=POLITE_DEMO_MAX_PAGES,
            same_domain_only=True,
        )
        robots = await crawler.robots.fetch_robots(POLITE_DEMO_START_URL)
    finally:
        await crawler.close()
    stats = crawler.get_crawl_stats()

    print("\n=== robots.txt ===")
    print(f"{robots['robots_url']}: HTTP {robots['status']}, {robots['mode']}")
    for group in robots["groups"]:
        rules = ", ".join(
            f"{'Allow' if rule['allow'] else 'Disallow'} {rule['path']}"
            for rule in group["rules"]
        )
        print(f"  User-agent {', '.join(group['user_agents'])}: {rules or '-'}")
    crawl_delay = crawler.robots.get_crawl_delay(
        crawler.user_agent, POLITE_DEMO_START_URL
    )
    print(f"  Crawl-delay for {crawler.user_agent}: {crawl_delay or 'not set'}")

    print("\n=== Blocked by robots.txt ===")
    for url, user_agent in crawler.blocked_urls.items():
        print(f"  {url} ({user_agent})")
    if not crawler.blocked_urls:
        print("  none")

    fmt = format_seconds
    print("\n=== Crawl summary ===")
    print(f"Processed:     {len(results)} pages")
    print(f"Failed:        {len(crawler.failed_urls)}")
    for url, error in crawler.failed_urls.items():
        print(f"  {url}: {error}")
    print(f"Blocked:       {stats['blocked']}")
    print(f"Requests:      {stats['requests']} (retries: {stats['retries']})")
    print(f"Average speed: {stats['avg_rps']:.2f} req/s")
    print(
        f"Interval:      avg {fmt(stats['avg_interval'])}, "
        f"min {fmt(stats['min_interval'])} (expected >= {expected:.2f} s)"
    )
    print(f"Rate limiter:  avg wait {fmt(stats['avg_wait'])} per request")
    print(f"Time:          {stats['elapsed']:.1f} s")

    path = RESULTS_DIR / f"crawl_day4_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": [POLITE_DEMO_START_URL],
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": POLITE_DEMO_MAX_PAGES,
                "requests_per_second": 2.0,
                "min_delay": 0.5,
                "user_agent": crawler.user_agent,
            },
            "robots": robots,
            "stats": stats,
            "pages": results,
            "failed": crawler.failed_urls,
            "blocked": crawler.blocked_urls,
        },
    )
    print(f"Saved to:      {path}")


# --- Day 5: errors and retries demo ------------------------------------------

# httpbin.org answers with any status we ask for; each URL shows one case.
ERROR_DEMO_URLS = {
    "https://httpbin.org/status/404": "404: permanent, no retries",
    "https://httpbin.org/status/403": "403: permanent, no retries",
    "https://httpbin.org/status/500": "500: ServerError, only 1 retry",
    "https://httpbin.org/status/503": "503: retried until retries run out",
    "https://httpbin.org/status/429": "429: longer pauses, the domain slows down",
    "https://httpbin.org/status/503,200": "503 or 200 at random: may succeed on a retry",
    "https://httpbin.org/delay/3": "answers in 3 s: timeout, then a longer timeout works",
    "https://no-such-site.invalid/": "DNS error: NetworkError, 2 retries",
    "https://quotes.toscrape.com/": "a normal site: no errors",
}
ERROR_DEMO_MAX_PAGES = 20


def demo_retry_strategy() -> RetryStrategy:
    """The strategy from the task, with short pauses so the demo is quick."""
    return RetryStrategy(
        max_retries=3,
        backoff_factor=2.0,
        retry_on=[TransientError, NetworkError],
        base_delay=0.5,  # 0.5, 1, 2 s
        policies={
            RateLimitError: RetryPolicy(base_delay=1.0),  # 1, 2, 4 s
            ServerError: RetryPolicy(max_retries=1),
            NetworkError: RetryPolicy(max_retries=2),
        },
    )


async def demo_day5():
    """Day 5 demo: error types, retries, error statistics and a report."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    # Show "Result for ...: success after N retries" lines too.
    logging.getLogger("retry").setLevel(logging.INFO)
    logging.getLogger("circuit_breaker").setLevel(logging.INFO)

    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=1,
        retry_strategy=demo_retry_strategy(),
        total_timeout=2.0,  # /delay/3 fails at first...
        timeout_growth=2.5,  # ...and gets 5 s on the retry
        circuit_breaker=CircuitBreaker(
            failure_rate=0.6, window=8, min_requests=5, recovery_time=3.0
        ),
    )
    try:
        # 1. RetryStrategy on its own, as in the task.
        print("=== execute_with_retry(crawler.fetch_url, url) ===")
        url = "https://httpbin.org/status/503,200"
        strategy = demo_retry_strategy()
        try:
            await strategy.execute_with_retry(crawler.fetch_url, url)
            print(f"{url}: loaded after {strategy.stats.retries} retries\n")
        except CrawlerError as e:
            print(f"{url}: failed, {type(e).__name__} ({e})\n")

        # 2. A crawl over URLs with different errors.
        print("=== Crawl ===")
        for url, case in ERROR_DEMO_URLS.items():
            print(f"  {url:40} {case}")
        print()
        results = await crawler.crawl(
            start_urls=list(ERROR_DEMO_URLS),
            max_pages=ERROR_DEMO_MAX_PAGES,
            same_domain_only=True,
            progress_interval=None,
        )
    finally:
        await crawler.close()

    errors = crawler.get_error_stats()
    fmt = format_seconds
    print("\n=== Error statistics ===")
    print(f"Pages:            {len(results)} loaded, {len(crawler.failed_urls)} failed")
    print(
        f"Download calls:   {errors['calls']} "
        f"({errors['succeeded']} succeeded, {errors['failed']} failed)"
    )
    print("Errors by type:   (every failed attempt)")
    for name, count in sorted(errors["errors_by_type"].items()):
        print(f"  {name:20} {count}")
    print(f"Retries:          {errors['retries']}")
    print(f"Successful after a retry: {errors['succeeded_after_retry']}")
    print(f"Average retry:    {fmt(errors['avg_retry_time'])} (pause + attempt)")
    print(f"Circuits opened:  {errors['circuits_opened']}")
    print("Permanent errors:")
    for url, error in errors["permanent_errors"].items():
        print(f"  {url}: {error}")
    print("Failed pages:")
    for url, details in crawler.error_details.items():
        print(
            f"  {url}: {details['type']} ({details['message']}), "
            f"{details['attempts']} attempt(s)"
        )

    path = RESULTS_DIR / f"errors_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": ERROR_DEMO_URLS,
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": ERROR_DEMO_MAX_PAGES,
                "total_timeout": crawler.total_timeout,
                "timeout_growth": crawler.timeout_growth,
            },
            "error_stats": errors,
            "errors": crawler.error_details,
            "loaded": sorted(results),
        },
    )
    print(f"\nReport saved to:  {path}")


# --- Day 6: saving data demo ---------------------------------------------------

STORAGE_DEMO_START_URL = "https://quotes.toscrape.com/"
STORAGE_DEMO_MAX_PAGES = 30


def file_size(path: Path) -> str:
    size = path.stat().st_size if path.exists() else 0
    return f"{size / 1024:.1f} KB"


async def demo_day6():
    """Day 6 demo: one crawl saved to JSON Lines, JSON, CSV and SQLite."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("data_storage").setLevel(logging.INFO)  # write errors

    out = RESULTS_DIR / f"day6_{time.strftime('%Y%m%d_%H%M%S')}"
    storages = {
        "JSON Lines": JSONStorage(out / "pages.jsonl", batch_size=10),
        "JSON": JSONStorage(out / "pages.json", indent=2, batch_size=10),
        "CSV": CSVStorage(out / "pages.csv", batch_size=10),
        "SQLite": SQLiteStorage(out / "pages.db", batch_size=10),
    }
    db = storages["SQLite"]

    # 1. Crawl once; every page goes to all four files.
    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        requests_per_second=5.0,
        storage=MultiStorage(*storages.values()),
    )
    print(f"Crawling {STORAGE_DEMO_START_URL}, max_pages={STORAGE_DEMO_MAX_PAGES}")
    try:
        results = await crawler.crawl(
            start_urls=[STORAGE_DEMO_START_URL],
            max_pages=STORAGE_DEMO_MAX_PAGES,
            same_domain_only=True,
        )
    finally:
        await crawler.close()  # writes the last batches, closes the files

    # 2. What was written.
    print(f"\n=== Saved to {out} ===")
    print(f"Crawled pages: {len(results)}")
    print(
        f"{'format':12} {'file':12} {'saved':>6} {'batches':>8} {'errors':>7} {'size':>9}"
    )
    for name, storage in storages.items():
        stats = storage.get_stats()
        print(
            f"{name:12} {storage.path.name:12} {stats['saved']:>6} "
            f"{stats['batches']:>8} {stats['write_errors']:>7} "
            f"{file_size(storage.path):>9}"
        )

    # 3. Reading back: every format gives the same records.
    print("\n=== Reading back ===")
    records = {}
    for name, storage in storages.items():
        records[name] = {record["url"]: record async for record in storage.read()}
        print(f"{name:12} {len(records[name])} records")
    reference = records["SQLite"]
    same = all(found == reference for found in records.values())
    print(f"All formats hold the same data: {'yes' if same else 'NO'}")

    # 4. Statistics over the saved data.
    pages = list(reference.values())
    if not pages:
        return
    times = sorted(page["crawled_at"] for page in pages)
    links = [link for page in pages for link in page["links"]]
    print("\n=== Saved data ===")
    print(f"Pages:          {len(pages)}")
    print(f"Content types:  {dict(Counter(p['content_type'] for p in pages))}")
    print(f"Status codes:   {dict(Counter(p['status_code'] for p in pages))}")
    print(f"Text:           {sum(len(p['text']) for p in pages)} chars")
    print(f"Links:          {len(links)} ({len(set(links))} unique)")
    print(f"Crawled:        {times[0]:%H:%M:%S} - {times[-1]:%H:%M:%S} UTC")

    # 5. The database can be searched with SQL (indexes: url, domain, ...).
    print("\n=== SQLite queries ===")
    rows = await db.query("SELECT domain, COUNT(*) AS pages FROM pages GROUP BY domain")
    for row in rows:
        print(f"  {row['domain']}: {row['pages']} pages")
    print("Longest pages:")
    rows = await db.query(
        "SELECT url, LENGTH(text) AS chars FROM pages ORDER BY chars DESC LIMIT 3"
    )
    for row in rows:
        print(f"  {row['chars']:>6} chars  {row['url']}")
    print("Titles with 'love' in the url:")
    rows = await db.query(
        "SELECT url, title FROM pages WHERE url LIKE ? LIMIT 3", ("%love%",)
    )
    for row in rows:
        print(f"  {row['url']}: {row['title']}")


DEMOS = {
    "day3": demo_day3,
    "day4": demo_day4,
    "day5": demo_day5,
    "day6": demo_day6,
    "day7": demo_day7,
}

if __name__ == "__main__":
    os.chdir(ROOT)  # paths in config.yaml are relative to the project
    name = sys.argv[1] if len(sys.argv) > 1 else "day7"
    if name not in DEMOS:
        sys.exit(f"Unknown demo {name!r}; choose one of: {', '.join(DEMOS)}")
    asyncio.run(DEMOS[name]())
