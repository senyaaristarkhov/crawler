"""Day 7, item 2: CrawlerStats."""

import asyncio
from datetime import datetime

import aiohttp
import pytest

from main import AsyncCrawler
from utils import RetryStrategy
from stats import CrawlerStats
from utils import RobotsParser


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return FakeClock()


class TestCrawlerStats:
    def test_empty(self, clock):
        stats = CrawlerStats(clock).get_stats()
        assert stats["total_pages"] == stats["successful"] == stats["failed"] == 0
        assert stats["success_rate"] == stats["pages_per_sec"] == 0.0
        assert stats["avg_page_time"] == 0.0
        assert stats["status_codes"] == {} and stats["top_domains"] == []
        assert stats["finished_at"] is None

    def test_pages(self, clock):
        stats = CrawlerStats(clock)
        stats.record_page("https://a.com/1", ok=True, seconds=1.0)
        stats.record_page("https://a.com/2", ok=True, seconds=2.0)
        stats.record_page("https://a.com/3", ok=False, seconds=3.0)
        stats.record_blocked("https://a.com/private")
        result = stats.get_stats()
        assert result["total_pages"] == 3  # blocked pages are not processed
        assert result["successful"] == 2 and result["failed"] == 1
        assert result["blocked"] == 1
        assert result["success_rate"] == pytest.approx(2 / 3)
        assert result["avg_page_time"] == pytest.approx(2.0)

    def test_requests_and_status_codes(self, clock):
        stats = CrawlerStats(clock)
        for status in (200, 503, 200, 404, 301):
            stats.record_response(status)
        stats.record_no_response("RequestTimeoutError")
        stats.record_no_response("RequestTimeoutError")
        stats.record_no_response("NetworkError")
        result = stats.get_stats()
        assert result["requests"] == 8
        assert result["successful_requests"] == 3  # 200, 200, 301
        assert result["failed_requests"] == 5
        assert result["status_codes"] == {200: 2, 301: 1, 404: 1, 503: 1}
        assert list(result["status_codes"]) == [200, 301, 404, 503]  # sorted
        assert result["errors_without_response"] == {
            "RequestTimeoutError": 2,
            "NetworkError": 1,
        }

    def test_speed_and_elapsed(self, clock):
        stats = CrawlerStats(clock)
        for i in range(10):
            stats.record_page(f"https://a.com/{i}", ok=True, seconds=0.1)
            stats.record_response(200)
        clock.now += 4.0
        result = stats.get_stats()
        assert result["elapsed"] == pytest.approx(4.0)
        assert result["pages_per_sec"] == pytest.approx(2.5)
        assert result["requests_per_sec"] == pytest.approx(2.5)

    def test_finish_stops_the_clock(self, clock):
        stats = CrawlerStats(clock)
        clock.now += 5.0
        stats.finish()
        clock.now += 100.0
        stats.finish()  # a second call changes nothing
        result = stats.get_stats()
        assert result["elapsed"] == pytest.approx(5.0)
        started = datetime.fromisoformat(result["started_at"])
        finished = datetime.fromisoformat(result["finished_at"])
        assert started <= finished and started.tzinfo is not None

    def test_top_domains(self, clock):
        stats = CrawlerStats(clock)
        for i in range(3):
            stats.record_page(f"https://b.com/{i}", ok=True, seconds=0)
        stats.record_page("https://a.com/1", ok=True, seconds=0)
        stats.record_page("https://a.com/2", ok=False, seconds=0)
        stats.record_page("https://a.com/3", ok=True, seconds=0)
        stats.record_blocked("https://a.com/x")
        stats.record_page("https://c.com/", ok=False, seconds=0)
        top = stats.top_domains()
        assert [row["domain"] for row in top] == [
            "a.com",
            "b.com",
            "c.com",
        ]  # tie: by name
        assert top[0] == {
            "domain": "a.com",
            "pages": 3,
            "successful": 2,
            "failed": 1,
            "blocked": 1,
        }
        assert stats.top_domains(limit=1) == top[:1]
        assert len(stats.get_stats(top=2)["top_domains"]) == 2


# --- Collected by AsyncCrawler -----------------------------------------------------


def http_error(status: int):
    return aiohttp.ClientResponseError(None, (), status=status)


def run_crawl(answers: dict, robots_txt: str | None = None, **crawl_kwargs):
    """answers: url -> list of results per attempt (str = page, exception)."""
    crawler = AsyncCrawler(
        max_concurrent=3,
        max_depth=0,
        respect_robots=robots_txt is not None,
        retry_strategy=RetryStrategy(base_delay=0, max_delay=0),
    )
    if robots_txt is not None:

        async def robots_fetcher(url):
            return 200, robots_txt

        crawler.robots = RobotsParser(crawler.user_agent, fetcher=robots_fetcher)

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        await asyncio.sleep(0)
        attempts = answers[url]
        answer = attempts.pop(0) if len(attempts) > 1 else attempts[0]
        if isinstance(answer, BaseException):
            raise answer
        return answer, 200, "text/html"

    crawler.fetch_url = fake_fetch_url

    async def scenario():
        try:
            await crawler.crawl(list(answers), progress_interval=None, **crawl_kwargs)
        finally:
            await crawler.close()

    asyncio.run(scenario())
    return crawler


class TestCrawlerCollectsStats:
    def test_pages_requests_and_codes(self):
        crawler = run_crawl(
            {
                "https://a.com/ok": ["<p>ok</p>"],
                "https://a.com/retried": [http_error(503), "<p>ok</p>"],
                "https://a.com/missing": [http_error(404)],
                "https://b.com/slow": [asyncio.TimeoutError()],
            }
        )
        stats = crawler.stats.get_stats()
        assert stats["total_pages"] == 4
        assert stats["successful"] == 2 and stats["failed"] == 2
        # ok: 1, retried: 2, missing: 1, slow: 4 (3 retries)
        assert stats["requests"] == 8
        assert stats["status_codes"] == {200: 2, 404: 1, 503: 1}
        assert stats["errors_without_response"] == {"RequestTimeoutError": 4}
        assert stats["successful_requests"] == 2 and stats["failed_requests"] == 6
        assert stats["top_domains"][0] == {
            "domain": "a.com",
            "pages": 3,
            "successful": 2,
            "failed": 1,
            "blocked": 0,
        }
        assert stats["finished_at"] is not None
        assert stats["avg_page_time"] > 0

    def test_blocked_pages(self):
        crawler = run_crawl(
            {"https://a.com/": ["<p/>"], "https://a.com/private": ["<p/>"]},
            robots_txt="User-agent: *\nDisallow: /private\n",
        )
        stats = crawler.stats.get_stats()
        assert stats["total_pages"] == 1
        assert stats["blocked"] == 1
        assert stats["requests"] == 1  # the blocked page was not downloaded

    def test_every_crawl_starts_from_zero(self):
        crawler = run_crawl({"https://a.com/": ["<p/>"]})
        first = crawler.stats

        async def again():
            try:
                await crawler.crawl(["https://a.com/"], progress_interval=None)
            finally:
                await crawler.close()

        asyncio.run(again())
        assert crawler.stats is not first
        assert crawler.stats.total_pages == 1
