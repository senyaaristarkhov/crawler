"""Day 7, item 10: performance on a local test site (benchmarks/).

Tests marked perf take about a minute and are skipped by default:
    python -m pytest -m perf
The numbers are checked with a wide margin: they must hold on a slower
machine too. The real numbers: python benchmarks/benchmark.py
"""

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "benchmarks"))

from benchmark import (  # noqa: E402 (after the path is set)
    async_crawl,
    local_site,
    memory,
    run_async,
    sync_crawl,
    timed,
)
from main import PAGE_SUMMARY_KEYS  # noqa: E402

LATENCY = 0.05  # seconds per response, like a fast real site


@pytest.fixture(scope="module")
def site():
    with local_site(latency=LATENCY) as url:
        yield url


# --- correctness of the optimizations (fast, always run) -------------------


@pytest.fixture(scope="module")
def fast_site():
    with local_site(latency=0) as url:
        yield url


def test_parse_workers_give_the_same_pages(fast_site):
    # One request at a time: the same 40 pages are taken in both crawls.
    in_loop = asyncio.run(async_crawl(fast_site, 40, 1)).processed_urls
    in_processes = asyncio.run(
        async_crawl(fast_site, 40, 1, parse_workers=2)
    ).processed_urls
    assert set(in_loop) == set(in_processes)
    for url, page in in_loop.items():
        other = in_processes[url]
        assert {k: v for k, v in page.items() if k != "crawled_at"} == {
            k: v for k, v in other.items() if k != "crawled_at"
        }


def test_keep_pages_false_keeps_a_summary(fast_site, tmp_path):
    crawler = asyncio.run(
        async_crawl(fast_site, 20, storage_dir=tmp_path, keep_pages=False)
    )
    pages = list(crawler.processed_urls.values())
    assert len(pages) == 20
    assert all(set(page) == set(PAGE_SUMMARY_KEYS) for page in pages)
    assert pages[0]["title"].startswith("Page 0")
    # The storage still gets whole pages.
    saved = (tmp_path / "pages.jsonl").read_text(encoding="utf-8")
    assert '"links"' in saved and '"text"' in saved


# --- performance (slow) -----------------------------------------------------


@pytest.mark.perf
def test_async_is_much_faster_than_sync(site):
    sync_pages, sync_seconds = timed(sync_crawl, site, 100)
    async_pages, async_seconds = run_async(site, 100)
    assert sync_pages == async_pages == 100
    # 100 pages one by one take 100 x 50 ms = 5 s at least; 20 at once
    # could be 20 times faster. Measured: ~10x.
    assert sync_seconds / async_seconds > 4


@pytest.mark.perf
def test_speed_does_not_drop_with_size(site):
    speed = {}
    for pages in (100, 500, 1000):
        done, seconds = run_async(site, pages)
        speed[pages] = done / seconds
    # No part of the crawler gets slower with more pages (a list searched
    # for every link would): 1000 pages go at least as fast as 100, give
    # or take. Measured: ~200 pages/s for 100, ~270 for 1000.
    assert speed[1000] > 0.7 * speed[100]
    assert speed[500] > 0.7 * speed[100]


@pytest.mark.perf
def test_memory(site):
    whole = memory(site, 1000, keep_pages=True)
    summary = memory(site, 1000, keep_pages=False)
    # Measured: 16 KB per page kept with whole pages, under 1 KB without.
    assert whole["kept"] / 1000 < 40 * 1024
    assert summary["kept"] / 1000 < 3 * 1024
    assert summary["peak"] < whole["peak"]
    assert summary["peak"] < 30 * 1024 * 1024
