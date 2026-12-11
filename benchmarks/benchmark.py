"""Performance of the crawler on a local test site (day 7, item 10).

    python benchmarks/benchmark.py              # everything (about a minute)
    python benchmarks/benchmark.py compare      # async vs a synchronous crawler
    python benchmarks/benchmark.py scale        # 100, 500, 1000 pages
    python benchmarks/benchmark.py concurrency  # 1 ... 50 parallel requests
    python benchmarks/benchmark.py workers      # HTML parsing in processes
    python benchmarks/benchmark.py memory       # memory per page
    python benchmarks/benchmark.py parser       # milliseconds to parse a page
    python benchmarks/benchmark.py profile      # where the time goes

The site (fake_site.py) runs in its own process, so it does not compete
with the crawler for the event loop. Every response comes after --latency
seconds, like a real server behind a network. No internet is needed.
"""

import argparse
import asyncio
import cProfile
import gc
import http.client
import io
import pstats
import socket
import subprocess
import sys
import tempfile
import time
import tracemalloc
from collections import deque
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent / "src" / "crawler"))

from main import AsyncCrawler, HTMLParser  # noqa: E402
from models import JSONStorage  # noqa: E402

# --- the test site --------------------------------------------------------


@contextmanager
def local_site(pages: int = 1111, latency: float = 0.05):
    """Run fake_site.py in a child process; yields the start URL."""
    with socket.socket() as sock:  # a free port
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen(
        [
            sys.executable,
            str(HERE / "fake_site.py"),
            f"--port={port}",
            f"--pages={pages}",
            f"--latency={latency}",
        ]
    )
    try:
        deadline = time.monotonic() + 15
        while True:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                if time.monotonic() > deadline or process.poll() is not None:
                    raise RuntimeError("the test site did not start")
                time.sleep(0.05)
        yield f"http://127.0.0.1:{port}/page/0"
    finally:
        process.terminate()
        process.wait(5)


# --- the two crawlers -----------------------------------------------------


def sync_crawl(start_url: str, max_pages: int, max_depth: int = 3) -> int:
    """The baseline: one page at a time, the same HTML parser.

    One keep-alive connection, breadth-first, no robots.txt or retries:
    the simplest synchronous crawler, the best case for it.
    """
    parser = HTMLParser()
    site = urlparse(start_url)
    conn = http.client.HTTPConnection(site.hostname, site.port, timeout=30)
    queue, seen, done = deque([(start_url, 0)]), {start_url}, 0
    try:
        while queue and done < max_pages:
            url, depth = queue.popleft()
            conn.request("GET", urlparse(url).path)
            response = conn.getresponse()
            html = response.read().decode("utf-8")
            done += 1
            if response.status != 200:
                continue
            page = parser.parse(html, url)
            if depth < max_depth:
                for link in page["links"]:
                    if link not in seen:
                        seen.add(link)
                        queue.append((link, depth + 1))
    finally:
        conn.close()
    return done


async def async_crawl(
    start_url: str,
    max_pages: int,
    concurrency: int = 20,
    storage_dir: Path | None = None,
    **options,
) -> AsyncCrawler:
    """AsyncCrawler with everything on, as a user would run it.

    max_per_domain = concurrency: the test site is one domain, and the
    default of 2 requests per domain is politeness, not a speed limit.
    """
    storage = JSONStorage(storage_dir / "pages.jsonl") if storage_dir else None
    crawler = AsyncCrawler(
        max_concurrent=concurrency,
        max_per_domain=concurrency,
        max_depth=3,
        respect_robots=True,
        storage=storage,
        **options,
    )
    try:
        await crawler.crawl([start_url], max_pages=max_pages, progress_interval=None)
    finally:
        await crawler.close()
    return crawler


# --- measuring ------------------------------------------------------------


def timed(func, *args, **kwargs):
    start = time.perf_counter()
    result = func(*args, **kwargs)
    return result, time.perf_counter() - start


def run_async(start_url, max_pages, concurrency=20, storage_dir=None, **options):
    crawler, seconds = timed(
        asyncio.run,
        async_crawl(start_url, max_pages, concurrency, storage_dir, **options),
    )
    pages = crawler.stats.total_pages
    assert pages == max_pages and crawler.stats.failed == 0, crawler.get_crawl_stats()
    return pages, seconds


def memory(start_url: str, max_pages: int, keep_pages: bool = True) -> dict:
    """Python memory of a crawl with a JSON Lines storage (tracemalloc):
    the peak and what the crawler keeps after it."""
    with tempfile.TemporaryDirectory() as tmp:
        gc.collect()
        tracemalloc.start()
        crawler = asyncio.run(
            async_crawl(
                start_url, max_pages, storage_dir=Path(tmp), keep_pages=keep_pages
            )
        )
        gc.collect()
        kept, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        del crawler
    return {"peak": peak, "kept": kept}


def mb(size: float) -> str:
    return f"{size / 1024 / 1024:.1f} MB"


def table(header: list[str], rows: list[list]) -> None:
    rows = [[str(cell) for cell in row] for row in rows]
    widths = [max(len(r[i]) for r in [header, *rows]) for i in range(len(header))]
    line = lambda r: "  ".join(c.rjust(w) for c, w in zip(r, widths))  # noqa: E731
    print(line(header))
    print("  ".join("-" * w for w in widths))
    for row in rows:
        print(line(row))
    print()


# --- scenarios ------------------------------------------------------------


def compare(latency: float) -> None:
    print(f"Async vs sync, 100 pages, {latency * 1000:.0f} ms per response")
    with local_site(latency=latency) as url:
        sync_pages, sync_s = timed(sync_crawl, url, 100)
        async_pages, async_s = run_async(url, 100)
    table(
        ["crawler", "pages", "seconds", "pages/s", "speed-up"],
        [
            ["sync", sync_pages, f"{sync_s:.2f}", f"{sync_pages / sync_s:.1f}", "1.0x"],
            [
                "async, 20 at once",
                async_pages,
                f"{async_s:.2f}",
                f"{async_pages / async_s:.1f}",
                f"{sync_s / async_s:.1f}x",
            ],
        ],
    )


def scale(latency: float) -> None:
    print(f"Scalability: 20 requests at once, {latency * 1000:.0f} ms per response")
    rows = []
    with local_site(latency=latency) as url:
        for pages in (100, 500, 1000):
            done, seconds = run_async(url, pages)
            rows.append([pages, f"{seconds:.2f}", f"{done / seconds:.1f}"])
    table(["pages", "seconds", "pages/s"], rows)


def concurrency(latency: float) -> None:
    print(f"Parallel requests, 500 pages, {latency * 1000:.0f} ms per response")
    rows = []
    with local_site(latency=latency) as url:
        for n in (1, 5, 10, 20, 50):
            done, seconds = run_async(url, 500 if n > 1 else 100, n)
            rows.append([n, done, f"{seconds:.2f}", f"{done / seconds:.1f}"])
    table(["at once", "pages", "seconds", "pages/s"], rows)


def memory_use(latency: float) -> None:
    print("Memory (Python objects, tracemalloc), pages saved to JSON Lines")
    rows = []
    with local_site(latency=latency) as url:
        for keep in (True, False):
            for pages in (100, 500, 1000):
                used = memory(url, pages, keep_pages=keep)
                rows.append(
                    [
                        keep,
                        pages,
                        mb(used["peak"]),
                        mb(used["kept"]),
                        f"{used['kept'] / pages / 1024:.1f} KB",
                    ]
                )
    table(["keep_pages", "pages", "peak", "kept after", "kept per page"], rows)


def workers(latency: float) -> None:
    print(f"HTML parsing in processes: 1000 pages, 50 at once, {latency * 1000:.0f} ms")
    print("(warm: the same crawler again, its worker processes already started)")
    rows = []
    with local_site(latency=latency) as url:
        for n in (0, 2, 4, 8):
            first, warm = asyncio.run(crawl_twice(url, 1000, 50, parse_workers=n))
            rows.append(
                [
                    n or "0 (in the loop)",
                    f"{first:.2f}",
                    f"{1000 / first:.0f}",
                    f"{warm:.2f}",
                    f"{1000 / warm:.0f}",
                ]
            )
    table(["parse_workers", "first, s", "pages/s", "warm, s", "pages/s"], rows)


async def crawl_twice(url, max_pages, concurrency, **options):
    crawler = AsyncCrawler(
        max_concurrent=concurrency,
        max_per_domain=concurrency,
        respect_robots=True,
        **options,
    )
    times = []
    try:
        for _ in range(2):
            start = time.perf_counter()
            await crawler.crawl([url], max_pages=max_pages, progress_interval=None)
            times.append(time.perf_counter() - start)
    finally:
        await crawler.close()
    return times


def parser_speed(latency: float) -> None:
    from fake_site import page_html

    pages = [page_html(i, 1111) for i in range(200)]
    parser = HTMLParser()
    _, seconds = timed(lambda: [parser.parse(html, "http://x/") for html in pages])
    per_page = seconds / len(pages) * 1000
    print(f"Parsing one page (~{len(pages[0]) // 1024} KB): {per_page:.2f} ms")
    print()


def profile(latency: float) -> None:
    print("Where the time goes: 1000 pages, top functions by own time")
    with local_site(latency=latency) as url:
        profiler = cProfile.Profile()
        profiler.enable()
        asyncio.run(async_crawl(url, 1000))
        profiler.disable()
    out = io.StringIO()
    pstats.Stats(profiler, stream=out).sort_stats("tottime").print_stats(15)
    print(out.getvalue())


SCENARIOS = {
    "compare": compare,
    "scale": scale,
    "concurrency": concurrency,
    "workers": workers,
    "memory": memory_use,
    "parser": parser_speed,
    "profile": profile,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("scenario", nargs="*", choices=[*SCENARIOS, []], default=[])
    parser.add_argument("--latency", type=float, default=0.05, help="seconds (0.05)")
    args = parser.parse_args()
    for name in args.scenario or [s for s in SCENARIOS if s != "profile"]:
        SCENARIOS[name](args.latency)


if __name__ == "__main__":
    main()
