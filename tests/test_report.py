"""Day 7, item 3: JSON export and the HTML report."""

import asyncio
import json
import re

import aiohttp
import pytest

import stats as report
from models import JSONStorage, MultiStorage, SQLiteStorage
from main import AsyncCrawler
from utils import RetryStrategy
from stats import CrawlerStats
from utils import RobotsParser


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def http_error(status: int):
    return aiohttp.ClientResponseError(None, (), status=status)


SITE = {
    "https://a.com/": "<a href='/1'>1</a><a href='/2'>2</a><a href='/private'>p</a>",
    "https://a.com/1": "<p>one</p>",
    "https://a.com/2": http_error(404),
    "https://b.com/": "<p>b</p>",
}


def crawled(site=SITE, **crawler_kwargs) -> AsyncCrawler:
    crawler = AsyncCrawler(
        max_concurrent=3,
        max_depth=1,
        respect_robots=True,
        retry_strategy=RetryStrategy(base_delay=0, max_delay=0),
        **crawler_kwargs,
    )

    async def robots_fetcher(url):
        return 200, "User-agent: *\nDisallow: /private\n"

    crawler.robots = RobotsParser(crawler.user_agent, fetcher=robots_fetcher)

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        await asyncio.sleep(0)
        answer = site[url]
        if isinstance(answer, Exception):
            raise answer
        return answer, 200, "text/html"

    crawler.fetch_url = fake_fetch_url

    async def scenario():
        try:
            await crawler.crawl(
                ["https://a.com/", "https://b.com/"], progress_interval=None
            )
        finally:
            await crawler.close()

    asyncio.run(scenario())
    return crawler


@pytest.fixture(scope="module")
def crawler():
    return crawled()


# --- timeline -------------------------------------------------------------------------


class TestTimeline:
    def test_pages_per_interval(self):
        clock = FakeClock()
        stats = CrawlerStats(clock)
        for offset in (0.5, 1.0, 1.2, 3.9):
            clock.now = offset
            stats.record_page("https://a.com/", ok=True, seconds=0)
        clock.now = 4.0
        stats.finish()
        timeline = stats.timeline(buckets=4)
        assert [bucket["pages"] for bucket in timeline] == [1, 2, 0, 1]
        assert timeline[0]["start"] == 0 and timeline[-1]["end"] == pytest.approx(4.0)

    def test_empty(self):
        assert CrawlerStats(FakeClock()).timeline() == []

    def test_all_pages_at_once(self):
        stats = CrawlerStats(FakeClock())  # the clock never moves
        stats.record_page("https://a.com/", ok=True, seconds=0)
        assert stats.timeline() == [{"start": 0.0, "end": 0.0, "pages": 1}]


# --- get_report / JSON ------------------------------------------------------------------


class TestReportData:
    def test_contents(self, crawler):
        data = crawler.get_report()
        stats = data["stats"]
        assert stats["total_pages"] == 4  # /, /1, /2 (404), b.com/
        assert stats["successful"] == 3 and stats["failed"] == 1
        assert stats["blocked"] == 1
        assert list(data["failed_pages"]) == ["https://a.com/2"]
        assert list(data["blocked_pages"]) == ["https://a.com/private"]
        assert data["settings"]["start_urls"] == ["https://a.com/", "https://b.com/"]
        assert data["settings"]["respect_robots"] is True
        assert sum(bucket["pages"] for bucket in data["timeline"]) == 4

    def test_export_to_json(self, crawler, tmp_path):
        path = crawler.export_to_json(tmp_path / "out" / "stats.json")
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["stats"]["total_pages"] == 4
        assert data["stats"]["status_codes"] == {
            "200": 3,
            "404": 1,
        }  # JSON keys are str
        assert data["errors"]["failed_by_type"] == {"PermanentError": 1}

    def test_storage_stats_are_included(self, tmp_path):
        storage = MultiStorage(
            JSONStorage(tmp_path / "pages.jsonl"), SQLiteStorage(tmp_path / "pages.db")
        )
        data = crawled(storage=storage).get_report()
        assert set(data["storage"]) == {
            "JSONStorage pages.jsonl",
            "SQLiteStorage pages.db",
        }
        assert data["storage"]["SQLiteStorage pages.db"]["saved"] == 3


# --- HTML ------------------------------------------------------------------------------


class TestHtmlReport:
    def test_sections(self, crawler, tmp_path):
        html = crawler.export_to_html_report(tmp_path / "report.html").read_text(
            encoding="utf-8"
        )
        assert html.startswith("<!DOCTYPE html>")
        for title in (
            "Pages processed",
            "Pages finished over time",
            "Responses by status code",
            "Top domains",
            "Errors and retries",
            "Failed pages (1)",
            "Blocked by robots.txt (1)",
            "Settings",
        ):
            assert title in html
        assert "HTTP 404" in html
        assert html.count("Show as table") == 3  # every chart has a table

    def test_self_contained(self, crawler):
        html = report.render_html(crawler.get_report())
        assert not re.search(r"<(script|link|img)[^>]+(src|href)=", html)

    def test_page_text_is_escaped(self, crawler):
        data = crawler.get_report()
        data["failed_pages"] = {
            "https://evil.com/<script>alert(1)</script>": {
                "type": "PermanentError",
                "message": '<img src=x onerror="alert(1)">',
                "status": 404,
                "attempts": 1,
            }
        }
        html = report.render_html(data)
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
        assert "<img src=x" not in html

    def test_long_lists_are_cut(self, crawler):
        data = crawler.get_report()
        data["blocked_pages"] = {f"https://a.com/{i}": "bot" for i in range(250)}
        html = report.render_html(data)
        assert "Blocked by robots.txt (250)" in html
        assert f"First {report.TABLE_LIMIT} of 250" in html
        assert "https://a.com/249" not in html

    def test_empty_crawl(self):
        crawler = AsyncCrawler()
        html = report.render_html(crawler.get_report())
        assert "Pages processed" in html
        assert "Pages finished over time" not in html  # no chart without data

    def test_bar_widths(self, crawler):
        html = report.render_html(crawler.get_report())
        # 200 is the biggest status: its bar is full width
        assert 'data-tip="3 responses\nHTTP 200"' in html
        assert 'style="width:100.00%"' in html


@pytest.mark.parametrize(
    "value, expected",
    [(0, 2), (1, 2), (3, 5), (7, 10), (40, 50), (100, 100), (101, 200)],
)
def test_nice_ceiling(value, expected):
    assert report._nice_ceiling(value) == expected
