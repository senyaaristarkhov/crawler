"""Tests for HTMLParser, AsyncCrawler, CrawlerQueue, day 4 politeness
and day 5 error handling.

All tests work offline: HTML is given as strings, and network calls
are replaced with stubs (a fake site is a dict {url: html}).
"""

import asyncio
import logging
import time
from collections import Counter

import aiohttp
import pytest
from bs4 import BeautifulSoup

from utils import CircuitBreaker
from models import (
    CrawlerError,
    NetworkError,
    ParseError,
    PermanentError,
    RateLimitError,
    RequestTimeoutError,
    ServerError,
    TransientError,
    classify_error,
    describe_error,
)
from main import AsyncCrawler, HTMLParser
from utils import RetryPolicy, RetryStrategy
from utils import (
    CrawlerQueue,
    RateLimiter,
    RequestMonitor,
    RobotsParser,
    SemaphoreManager,
)

BASE_URL = "https://site.com/blog/post1"

RESULT_KEYS = {
    "url",
    "title",
    "text",
    "links",
    "metadata",
    "images",
    "headings",
    "tables",
    "lists",
}

VALID_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>  Test&nbsp;Page  </title>
    <meta name="Description" content="Page description">
    <meta name="keywords" content="python, crawler">
    <meta property="og:type" content="article">
    <style>body { color: red; }</style>
    <script>var hidden = "script text";</script>
</head>
<body>
    <h1>Main <b>Title</b></h1>
    <h2>Section</h2>
    <h3>Subsection</h3>
    <p>First paragraph.</p>
    <p>Second   paragraph
       on two lines.</p>
    <a href="/about">About</a>
    <a href="https://external.com/page">External</a>
    <img src="/img/cat.png" alt="A cat">
    <img src="https://cdn.com/dog.jpg">
    <table>
        <tr><th>City</th><th>Population</th></tr>
        <tr><td>Moscow</td><td>13M</td></tr>
    </table>
    <ul><li>One</li><li>Two</li></ul>
    <ol><li>First</li></ol>
</body>
</html>
"""


@pytest.fixture
def parser() -> HTMLParser:
    return HTMLParser()


def parse(parser: HTMLParser, html, url: str = BASE_URL) -> dict:
    return asyncio.run(parser.parse_html(html, url))


def soup_of(html: str) -> BeautifulSoup:
    return BeautifulSoup(html, "lxml")


# --- Valid HTML --------------------------------------------------------------


class TestValidHtml:
    def test_result_has_all_fields(self, parser):
        result = parse(parser, VALID_HTML)
        assert set(result) == RESULT_KEYS
        assert result["url"] == BASE_URL

    def test_title_is_cleaned(self, parser):
        assert parse(parser, VALID_HTML)["title"] == "Test Page"

    def test_text_contains_body_only(self, parser):
        text = parse(parser, VALID_HTML)["text"]
        assert "First paragraph." in text
        assert "Second paragraph on two lines." in text
        assert "Test Page" not in text  # <title> lives in <head>
        assert "script text" not in text
        assert "color: red" not in text

    def test_text_with_selector(self, parser):
        soup = soup_of("<div class='main'><p>Inside</p></div><p>Outside</p>")
        assert parser.extract_text(soup, ".main") == "Inside"

    def test_text_with_missing_selector_is_empty(self, parser):
        soup = soup_of("<p>Text</p>")
        assert parser.extract_text(soup, "article") == ""

    def test_metadata(self, parser):
        metadata = parse(parser, VALID_HTML)["metadata"]
        assert metadata["title"] == "Test Page"
        assert metadata["description"] == "Page description"
        assert metadata["keywords"] == "python, crawler"
        assert metadata["og:type"] == "article"

    def test_metadata_keys_exist_when_missing(self, parser):
        metadata = parser.extract_metadata(soup_of("<p>No meta</p>"))
        assert metadata == {"title": "", "description": "", "keywords": ""}

    def test_headings(self, parser):
        headings = parse(parser, VALID_HTML)["headings"]
        assert headings["h1"] == ["Main Title"]
        assert headings["h2"] == ["Section"]
        assert headings["h3"] == ["Subsection"]

    def test_images(self, parser):
        images = parse(parser, VALID_HTML)["images"]
        assert images == {
            "https://site.com/img/cat.png": "A cat",
            "https://cdn.com/dog.jpg": "",
        }

    def test_tables(self, parser):
        tables = parse(parser, VALID_HTML)["tables"]
        assert tables == [[["City", "Population"], ["Moscow", "13M"]]]

    def test_lists(self, parser):
        lists = parse(parser, VALID_HTML)["lists"]
        assert lists == {"ul": [["One", "Two"]], "ol": [["First"]]}


# --- Broken HTML -------------------------------------------------------------


class TestBrokenHtml:
    @pytest.mark.parametrize("html", [None, "", "   \n  "])
    def test_empty_input_returns_empty_result(self, parser, html):
        result = parse(parser, html)
        assert set(result) == RESULT_KEYS
        assert result["title"] == ""
        assert result["text"] == ""
        assert result["links"] == []

    def test_empty_input_logs_warning(self, parser, caplog):
        with caplog.at_level(logging.WARNING):
            parse(parser, "")
        assert "Empty or invalid HTML" in caplog.text

    def test_unclosed_tags(self, parser):
        result = parse(parser, "<title>T</title><p>One<p>Two<div>Three")
        assert result["title"] == "T"
        assert result["text"] == "One Two Three"

    def test_wrong_nesting(self, parser):
        result = parse(parser, "<p><b><i>text</b></i></p>")
        assert result["text"] == "text"

    def test_no_html_and_body_tags(self, parser):
        result = parse(parser, "<h1>Head</h1><a href='/x'>link</a>")
        assert result["headings"]["h1"] == ["Head"]
        assert result["links"] == ["https://site.com/x"]

    def test_missing_title(self, parser):
        assert parse(parser, "<p>No title</p>")["title"] == ""

    def test_not_html_does_not_crash(self, parser):
        result = parse(parser, '{"key": 1}')
        assert set(result) == RESULT_KEYS
        assert result["links"] == []

    def test_broken_attribute_gives_no_garbage_link(self, parser):
        result = parse(parser, '<a href="/x>link</a><p>after</p>')
        assert result["links"] == []

    def test_failing_step_returns_partial_result(self, parser, caplog):
        def broken(soup):
            raise ValueError("boom")

        parser.extract_headings = broken
        with caplog.at_level(logging.WARNING):
            result = parse(parser, VALID_HTML)

        assert result["headings"] == {}
        assert result["title"] == "Test Page"  # other steps still work
        assert "https://site.com/about" in result["links"]
        assert "Parsing headings failed" in caplog.text


# --- Link extraction ---------------------------------------------------------


class TestLinkExtraction:
    def test_extracts_internal_and_external_links(self, parser):
        links = parse(parser, VALID_HTML)["links"]
        assert links == [
            "https://site.com/about",
            "https://external.com/page",
        ]

    def test_internal_only(self, parser):
        soup = soup_of(VALID_HTML)
        links = parser.extract_links(soup, BASE_URL, internal_only=True)
        assert links == ["https://site.com/about"]

    def test_skips_non_page_links(self, parser):
        soup = soup_of(
            "<a href='mailto:a@b.com'>m</a>"
            "<a href='tel:123'>t</a>"
            "<a href='javascript:void(0)'>j</a>"
            "<a href='#top'>anchor</a>"
            "<a href=''>empty</a>"
            "<a>no href</a>"
        )
        assert parser.extract_links(soup, BASE_URL) == []

    def test_removes_fragments_and_duplicates(self, parser):
        soup = soup_of(
            "<a href='/page'>1</a>"
            "<a href='/page'>2</a>"
            "<a href='/page#top'>3</a>"
            "<a href='https://site.com/page#x'>4</a>"
        )
        assert parser.extract_links(soup, BASE_URL) == ["https://site.com/page"]

    def test_keeps_order(self, parser):
        soup = soup_of("<a href='/b'>b</a><a href='/a'>a</a><a href='/c'>c</a>")
        assert parser.extract_links(soup, BASE_URL) == [
            "https://site.com/b",
            "https://site.com/a",
            "https://site.com/c",
        ]

    def test_invalid_url_is_skipped(self, parser):
        soup = soup_of("<a href='http://[::1/x'>bad</a><a href='/ok'>ok</a>")
        assert parser.extract_links(soup, BASE_URL) == ["https://site.com/ok"]

    def test_no_links(self, parser):
        assert parser.extract_links(soup_of("<p>Text</p>"), BASE_URL) == []


# --- Relative URL conversion -------------------------------------------------


class TestRelativeUrls:
    @pytest.mark.parametrize(
        ("href", "expected"),
        [
            ("/about", "https://site.com/about"),
            ("post2", "https://site.com/blog/post2"),
            ("./post3", "https://site.com/blog/post3"),
            ("../contacts", "https://site.com/contacts"),
            ("?page=2", "https://site.com/blog/post1?page=2"),
            ("//cdn.com/lib.js", "https://cdn.com/lib.js"),
            ("https://other.com/x", "https://other.com/x"),
            ("  /spaces  ", "https://site.com/spaces"),
        ],
    )
    def test_href_becomes_absolute(self, parser, href, expected):
        soup = soup_of(f"<a href='{href}'>link</a>")
        assert parser.extract_links(soup, BASE_URL) == [expected]

    def test_relative_image_src(self, parser):
        soup = soup_of("<img src='../img/a.png' alt='a'>")
        assert parser.extract_images(soup, BASE_URL) == {
            "https://site.com/img/a.png": "a"
        }

    def test_all_links_are_absolute(self, parser):
        for link in parse(parser, VALID_HTML)["links"]:
            assert link.startswith(("http://", "https://"))


# --- Day 3: helpers ----------------------------------------------------------


def page(*links: str) -> str:
    """HTML page that contains only the given links."""
    anchors = "".join(f"<a href='{link}'>link</a>" for link in links)
    return f"<html><body>{anchors}</body></html>"


def response(html: str, status: int = 200, content_type: str = "text/html"):
    """What fetch_url returns: (html, status_code, content_type)."""
    return html, status, content_type


def run_crawl(site: dict[str, str], start_urls: list[str], **crawl_kwargs):
    """Crawl a fake site; return (crawler, results, fetch counts per URL).

    URLs missing from `site` answer with HTTP 404.
    """
    max_depth = crawl_kwargs.pop("max_depth", 3)
    crawler = AsyncCrawler(max_concurrent=3, max_depth=max_depth)
    fetches = Counter()

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        fetches[url] += 1
        await asyncio.sleep(0)  # let other workers run, like real I/O
        if url not in site:
            raise aiohttp.ClientResponseError(None, (), status=404)
        return response(site[url])

    crawler.fetch_url = fake_fetch_url
    crawl_kwargs.setdefault("progress_interval", None)
    results = asyncio.run(crawler.crawl(start_urls, **crawl_kwargs))
    return crawler, results, fetches


# Chain of pages: / -> /1 -> /2 -> /3 -> /4
CHAIN_SITE = {
    "https://s.com/": page("/1"),
    "https://s.com/1": page("/2"),
    "https://s.com/2": page("/3"),
    "https://s.com/3": page("/4"),
    "https://s.com/4": page(),
}


# --- Day 3: priority queue ---------------------------------------------------


class TestCrawlerQueue:
    @staticmethod
    def take_all(queue: CrawlerQueue, count: int) -> list[str]:
        async def take():
            return [await queue.get_next() for _ in range(count)]

        return asyncio.run(take())

    def test_higher_priority_comes_first(self):
        queue = CrawlerQueue()
        queue.add_url("low", priority=0)
        queue.add_url("high", priority=10)
        queue.add_url("middle", priority=5)
        assert self.take_all(queue, 3) == ["high", "middle", "low"]

    def test_equal_priority_keeps_insertion_order(self):
        queue = CrawlerQueue()
        for url in ["c", "a", "b"]:
            queue.add_url(url)
        assert self.take_all(queue, 3) == ["c", "a", "b"]

    def test_negative_priority_goes_last(self):
        queue = CrawlerQueue()
        queue.add_url("negative", priority=-1)
        queue.add_url("default")
        assert self.take_all(queue, 2) == ["default", "negative"]

    def test_duplicate_url_is_rejected(self):
        queue = CrawlerQueue()
        assert queue.add_url("a") is True
        assert queue.add_url("a") is False
        assert queue.add_url("a", priority=100) is False
        assert queue.get_stats()["queued"] == 1

    def test_finished_url_cannot_be_added_again(self):
        async def scenario():
            queue = CrawlerQueue()
            queue.add_url("a")
            queue.mark_processed(await queue.get_next())
            return queue.add_url("a")

        assert asyncio.run(scenario()) is False

    def test_stats(self):
        async def scenario():
            queue = CrawlerQueue()
            for url in ["a", "b", "c", "d"]:
                queue.add_url(url)
            first, second, _ = [await queue.get_next() for _ in range(3)]
            queue.mark_processed(first)
            queue.mark_failed(second, "HTTP 404")
            return queue.get_stats()

        assert asyncio.run(scenario()) == {
            "queued": 1,
            "in_progress": 1,
            "processed": 1,
            "failed": 1,
            "skipped": 0,
            "seen": 4,
        }

    def test_mark_url_that_was_not_taken_raises(self):
        queue = CrawlerQueue()
        queue.add_url("a")
        with pytest.raises(ValueError):
            queue.mark_processed("a")  # never returned by get_next()

    def test_mark_twice_raises(self):
        async def scenario():
            queue = CrawlerQueue()
            queue.add_url("a")
            url = await queue.get_next()
            queue.mark_processed(url)
            queue.mark_failed(url, "again")

        with pytest.raises(ValueError):
            asyncio.run(scenario())

    def test_get_next_waits_for_new_url(self):
        async def scenario():
            queue = CrawlerQueue()
            waiter = asyncio.create_task(queue.get_next())
            await asyncio.sleep(0.01)
            assert not waiter.done()  # queue is empty, so it waits
            queue.add_url("late")
            return await asyncio.wait_for(waiter, 1)

        assert asyncio.run(scenario()) == "late"

    def test_shutdown_returns_none_and_rejects_new_urls(self):
        async def scenario():
            queue = CrawlerQueue()
            waiter = asyncio.create_task(queue.get_next())
            await asyncio.sleep(0)
            queue.shutdown()
            return await asyncio.wait_for(waiter, 1), queue.add_url("x")

        assert asyncio.run(scenario()) == (None, False)

    def test_join_returns_when_all_urls_are_marked(self):
        async def scenario():
            queue = CrawlerQueue()
            queue.add_url("a")
            queue.add_url("b")
            queue.mark_processed(await queue.get_next())
            queue.mark_failed(await queue.get_next(), "error")
            await asyncio.wait_for(queue.join(), 1)

        asyncio.run(scenario())  # would time out if join() hung

    def test_immediate_shutdown_drops_waiting_urls(self):
        async def scenario():
            queue = CrawlerQueue()
            for url in ["a", "b", "c"]:
                queue.add_url(url)
            url = await queue.get_next()
            queue.shutdown(immediate=True)
            queue.mark_processed(url)
            await asyncio.wait_for(queue.join(), 1)
            return queue.get_stats()

        stats = asyncio.run(scenario())
        assert stats["queued"] == 0
        assert stats["processed"] == 1


# --- Day 3: depth limit ------------------------------------------------------


class TestCrawlDepth:
    @pytest.mark.parametrize("max_depth", [0, 1, 2, 3, 4])
    def test_pages_deeper_than_max_depth_are_not_fetched(self, max_depth):
        _, results, fetches = run_crawl(
            CHAIN_SITE, ["https://s.com/"], max_depth=max_depth
        )
        assert len(results) == max_depth + 1
        assert sum(fetches.values()) == max_depth + 1
        assert all(page["depth"] <= max_depth for page in results.values())

    def test_depth_is_recorded_for_each_page(self):
        _, results, _ = run_crawl(CHAIN_SITE, ["https://s.com/"], max_depth=4)
        depths = {url: page["depth"] for url, page in results.items()}
        assert depths == {
            "https://s.com/": 0,
            "https://s.com/1": 1,
            "https://s.com/2": 2,
            "https://s.com/3": 3,
            "https://s.com/4": 4,
        }

    def test_page_gets_shortest_depth(self):
        # /target is linked from the start page (depth 1)
        # and from /a (which would make it depth 2).
        site = {
            "https://s.com/": page("/a", "/target"),
            "https://s.com/a": page("/target"),
            "https://s.com/target": page(),
        }
        _, results, _ = run_crawl(site, ["https://s.com/"], max_depth=2)
        assert results["https://s.com/target"]["depth"] == 1

    def test_every_start_url_has_depth_zero(self):
        site = {"https://a.com/": page(), "https://b.com/": page()}
        _, results, _ = run_crawl(
            site, ["https://a.com/", "https://b.com/"], max_depth=0
        )
        assert {page["depth"] for page in results.values()} == {0}
        assert len(results) == 2

    def test_max_pages_limits_crawl(self):
        site = {"https://s.com/": page(*[f"/p{i}" for i in range(20)])}
        site.update({f"https://s.com/p{i}": page() for i in range(20)})
        crawler, results, fetches = run_crawl(site, ["https://s.com/"], max_pages=5)
        assert len(results) == 5
        assert sum(fetches.values()) == 5
        assert len(crawler.visited_urls) == 5


# --- Day 3: URL filtering ----------------------------------------------------


FILTER_SITE = {
    "https://s.com/": page(
        "/blog/1",
        "/blog/drafts/2",
        "/about",
        "/login",
        "/files/report.PDF",
        "/img/photo.jpg?w=100",
        "/pdf-guide",
        "https://other.com/page",
        "mailto:me@s.com",
    ),
    **{
        f"https://s.com{path}": page()
        for path in [
            "/blog/1",
            "/blog/drafts/2",
            "/about",
            "/login",
            "/files/report.PDF",
            "/img/photo.jpg?w=100",
            "/pdf-guide",
        ]
    },
    "https://other.com/page": page(),
}


def crawled_paths(**crawl_kwargs) -> set[str]:
    _, results, _ = run_crawl(
        FILTER_SITE, ["https://s.com/"], max_depth=1, **crawl_kwargs
    )
    return {url.removeprefix("https://s.com") for url in results}


class TestUrlFiltering:
    def test_same_domain_only_skips_other_sites(self):
        assert "https://other.com/page" not in crawled_paths(same_domain_only=True)

    def test_other_sites_are_crawled_by_default(self):
        assert "https://other.com/page" in crawled_paths()

    def test_default_patterns_skip_files(self):
        paths = crawled_paths(same_domain_only=True)
        assert "/files/report.PDF" not in paths  # case-insensitive
        assert "/img/photo.jpg?w=100" not in paths  # extension before ?query
        assert "/pdf-guide" in paths  # "pdf" is not an extension here

    def test_empty_exclude_disables_default_patterns(self):
        paths = crawled_paths(same_domain_only=True, exclude_patterns=[])
        assert "/files/report.PDF" in paths
        assert "/img/photo.jpg?w=100" in paths

    def test_exclude_patterns(self):
        paths = crawled_paths(same_domain_only=True, exclude_patterns=[r"/login"])
        assert "/login" not in paths
        assert "/about" in paths

    def test_include_patterns(self):
        paths = crawled_paths(same_domain_only=True, include_patterns=[r"/blog/"])
        assert paths == {"/", "/blog/1", "/blog/drafts/2"}

    def test_exclude_wins_over_include(self):
        paths = crawled_paths(
            same_domain_only=True,
            include_patterns=[r"/blog/"],
            exclude_patterns=[r"/drafts/"],
        )
        assert paths == {"/", "/blog/1"}

    def test_start_url_is_not_filtered_by_patterns(self):
        paths = crawled_paths(include_patterns=[r"/nothing-matches/"])
        assert paths == {"/"}

    def test_single_string_is_accepted_as_pattern(self):
        paths = crawled_paths(same_domain_only=True, exclude_patterns=r"/login")
        assert "/login" not in paths
        assert "/about" in paths

    def test_invalid_regex_raises_value_error(self):
        with pytest.raises(ValueError, match="Invalid exclude pattern"):
            crawled_paths(exclude_patterns=[r"[unclosed"])

    def test_non_string_pattern_raises_type_error(self):
        with pytest.raises(TypeError):
            crawled_paths(include_patterns=[42])

    def test_only_http_links_are_followed(self):
        assert not any("mailto" in path for path in crawled_paths())


# --- Day 3: no duplicates ----------------------------------------------------


class TestNoDuplicates:
    def test_each_page_is_fetched_once(self):
        # Every page links to every other page, in several spellings.
        links = ["/", "/a", "/b", "https://s.com", "/a#top", "/b#"]
        site = {
            "https://s.com/": page(*links),
            "https://s.com/a": page(*links),
            "https://s.com/b": page(*links),
        }
        crawler, results, fetches = run_crawl(site, ["https://s.com"])
        assert set(results) == set(site)
        assert all(count == 1 for count in fetches.values())
        assert len(crawler.visited_urls) == 3

    def test_duplicate_start_urls_are_fetched_once(self):
        site = {"https://s.com/": page()}
        _, _, fetches = run_crawl(
            site, ["https://s.com", "https://s.com/", "https://s.com/#x"]
        )
        assert fetches == {"https://s.com/": 1}

    def test_failed_url_is_not_retried(self):
        # /missing (404) is linked from three pages.
        site = {
            "https://s.com/": page("/a", "/b", "/missing"),
            "https://s.com/a": page("/missing"),
            "https://s.com/b": page("/missing"),
        }
        crawler, _, fetches = run_crawl(site, ["https://s.com/"])
        assert fetches["https://s.com/missing"] == 1
        assert crawler.failed_urls == {"https://s.com/missing": "HTTP 404"}

    def test_visited_is_exactly_processed_plus_failed(self):
        site = {
            "https://s.com/": page("/a", "/missing"),
            "https://s.com/a": page("/"),
        }
        crawler, results, fetches = run_crawl(site, ["https://s.com/"])
        assert crawler.visited_urls == set(results) | set(crawler.failed_urls)
        assert set(results).isdisjoint(crawler.failed_urls)
        assert len(crawler.visited_urls) == sum(fetches.values())


# --- Day 3: semaphores -------------------------------------------------------


async def run_jobs(manager: SemaphoreManager, urls: list[str], duration=0.01):
    """Run one job per URL under the manager; return peak concurrency.

    The result is {"total": max active jobs, domain: max active jobs}.
    """
    active = Counter()
    peak = Counter()

    async def job(url):
        domain = url.split("/")[2]
        async with manager.acquire(url):
            active["total"] += 1
            active[domain] += 1
            peak["total"] = max(peak["total"], active["total"])
            peak[domain] = max(peak[domain], active[domain])
            await asyncio.sleep(duration)
            active["total"] -= 1
            active[domain] -= 1

    await asyncio.gather(*(job(url) for url in urls))
    return peak


class TestSemaphoreManager:
    def test_global_limit(self):
        manager = SemaphoreManager(max_concurrent=3, max_per_domain=10)
        urls = [f"https://s{i}.com/" for i in range(10)]  # all different
        assert asyncio.run(run_jobs(manager, urls))["total"] == 3

    def test_per_domain_limit(self):
        manager = SemaphoreManager(max_concurrent=10, max_per_domain=2)
        urls = [f"https://a.com/{i}" for i in range(6)]
        peak = asyncio.run(run_jobs(manager, urls))
        assert peak["a.com"] == 2
        assert peak["total"] == 2  # one domain cannot use more slots

    def test_domains_are_limited_separately(self):
        manager = SemaphoreManager(max_concurrent=10, max_per_domain=2)
        urls = [f"https://{d}.com/{i}" for d in "abc" for i in range(4)]
        peak = asyncio.run(run_jobs(manager, urls))
        assert peak["a.com"] == peak["b.com"] == peak["c.com"] == 2
        assert peak["total"] == 6

    def test_busy_domain_does_not_block_other_domains(self):
        # a.com allows one request at a time; b.com must not wait for
        # all a.com requests, even though they were started first.
        async def scenario():
            manager = SemaphoreManager(max_concurrent=3, max_per_domain=1)
            started = []

            async def job(url, duration):
                async with manager.acquire(url):
                    started.append(url)
                    await asyncio.sleep(duration)

            await asyncio.gather(
                job("https://a.com/1", 0.05),
                job("https://a.com/2", 0.05),
                job("https://a.com/3", 0.05),
                job("https://b.com/1", 0),
            )
            return started

        started = asyncio.run(scenario())
        assert started.index("https://b.com/1") == 1

    def test_stats_while_active_and_after(self):
        async def scenario():
            manager = SemaphoreManager(max_concurrent=5, max_per_domain=2)
            async with manager.acquire("https://a.com/1"):
                async with manager.acquire("https://b.com/1"):
                    during = manager.get_stats()
            return during, manager.get_stats()

        during, after = asyncio.run(scenario())
        assert during["active"] == 2
        assert during["active_by_domain"] == {"a.com": 1, "b.com": 1}
        assert after["active"] == 0
        assert after["active_by_domain"] == {}

    def test_slots_are_released_after_exception(self):
        async def scenario():
            manager = SemaphoreManager(max_concurrent=1, max_per_domain=1)
            with pytest.raises(RuntimeError):
                async with manager.acquire("https://a.com/"):
                    raise RuntimeError("download failed")
            # If the slot leaked, this would wait forever.
            async with asyncio.timeout(1):
                async with manager.acquire("https://a.com/"):
                    pass
            return manager.get_stats()

        stats = asyncio.run(scenario())
        assert stats["active"] == 0

    @pytest.mark.parametrize(
        ("max_concurrent", "max_per_domain"), [(0, 1), (1, 0), (-1, 2)]
    )
    def test_invalid_limits(self, max_concurrent, max_per_domain):
        with pytest.raises(ValueError):
            SemaphoreManager(max_concurrent, max_per_domain)

    def test_crawler_respects_per_domain_limit(self):
        site = {"https://s.com/": page(*[f"/p{i}" for i in range(12)])}
        site.update({f"https://s.com/p{i}": page() for i in range(12)})
        crawler = AsyncCrawler(max_concurrent=10, max_depth=1, max_per_domain=2)
        active = peak = 0

        async def fake_fetch_url(url, user_agent=None, timeout=None):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1
            return response(site[url])

        crawler.fetch_url = fake_fetch_url
        results = asyncio.run(crawler.crawl(["https://s.com/"], progress_interval=None))
        assert len(results) == 13
        assert peak == 2  # 10 workers, but only 2 requests to s.com at once


# --- Day 4: rate limiting, robots.txt, delays ---------------------------------

# Timing tests use real (short) sleeps. Timers on Windows tick every ~16 ms,
# so a measured gap may be that much shorter or longer than planned.
TOLERANCE = 0.02


def gaps(times: list[float]) -> list[float]:
    times = sorted(times)
    return [later - earlier for earlier, later in zip(times, times[1:])]


def acquire_times(limiter: RateLimiter, domains: list, **acquire_kwargs):
    """Call acquire() for every domain at once; return when each got through."""

    async def scenario():
        start = time.monotonic()

        async def one(domain):
            await limiter.acquire(domain, **acquire_kwargs)
            return time.monotonic() - start

        return await asyncio.gather(*(one(domain) for domain in domains))

    return asyncio.run(scenario())


class TestRateLimiter:
    def test_one_domain_requests_are_spaced(self):
        times = acquire_times(RateLimiter(requests_per_second=10), ["a.com"] * 4)
        assert min(times) < TOLERANCE  # the first one does not wait
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps(times))
        assert max(times) >= 0.3 - TOLERANCE

    def test_different_domains_do_not_wait_for_each_other(self):
        limiter = RateLimiter(requests_per_second=10)
        times = acquire_times(limiter, ["a.com", "b.com", "c.com", "d.com"])
        assert max(times) < 0.1 - TOLERANCE

    def test_each_domain_has_its_own_schedule(self):
        limiter = RateLimiter(requests_per_second=10)
        domains = ["a.com", "b.com"] * 3
        times = acquire_times(limiter, domains)
        by_domain = {"a.com": [], "b.com": []}
        for domain, moment in zip(domains, times):
            by_domain[domain].append(moment)
        for moments in by_domain.values():
            assert all(gap >= 0.1 - TOLERANCE for gap in gaps(moments))
        # 3 requests per domain take ~0.2 s, not 0.5 s as one queue would
        assert max(times) < 0.3

    def test_global_limit_spaces_all_domains(self):
        limiter = RateLimiter(requests_per_second=10, per_domain=False)
        times = acquire_times(limiter, ["a.com", "b.com", "c.com"])
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps(times))

    def test_min_delay_wins_over_fast_rate(self):
        limiter = RateLimiter(requests_per_second=100, min_delay=0.1)
        times = acquire_times(limiter, ["a.com"] * 3)
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps(times))

    def test_delay_argument_is_used_as_crawl_delay(self):
        limiter = RateLimiter(requests_per_second=100)
        times = acquire_times(limiter, ["a.com"] * 3, delay=0.1)
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps(times))

    def test_jitter_adds_random_extra_delay(self, monkeypatch):
        import utils

        monkeypatch.setattr(utils.random, "uniform", lambda low, high: high)
        limiter = RateLimiter(requests_per_second=100, jitter=0.1)
        times = acquire_times(limiter, ["a.com"] * 3)
        assert all(gap >= 0.11 - TOLERANCE for gap in gaps(times))

    def test_jitter_stays_in_range(self):
        limiter = RateLimiter(requests_per_second=10, jitter=0.05)
        intervals = [limiter._interval(0.0) for _ in range(200)]
        assert all(0.1 <= interval <= 0.15 for interval in intervals)
        assert len(set(intervals)) > 1  # really random

    def test_no_rate_means_no_waiting(self):
        times = acquire_times(RateLimiter(requests_per_second=None), ["a"] * 5)
        assert max(times) < TOLERANCE

    def test_acquire_returns_wait_time(self):
        async def scenario():
            limiter = RateLimiter(requests_per_second=10)
            return [await limiter.acquire("a.com") for _ in range(2)]

        first, second = asyncio.run(scenario())
        assert first == 0
        assert second == pytest.approx(0.1, abs=TOLERANCE)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"requests_per_second": 0},
            {"requests_per_second": -1},
            {"jitter": -0.1},
            {"min_delay": -1},
        ],
    )
    def test_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            RateLimiter(**kwargs)

    def test_domain_is_required_per_domain(self):
        with pytest.raises(ValueError):
            asyncio.run(RateLimiter().acquire())


ROBOTS_TXT = """
# comment line
Disallow: /ignored   # rules before any User-agent are ignored

User-agent: MyBot
User-agent: OtherBot
Disallow: /private
Allow: /private/public
Crawl-delay: 2

User-agent: *
Disallow: /admin
Disallow: /*.pdf$
Disallow: /search?
Disallow: /tmp/*/cache
Crawl-delay: 1
"""


def load_robots(status: int = 200, text: str = ROBOTS_TXT) -> RobotsParser:
    async def fetcher(url):
        return status, text

    robots = RobotsParser("MyBot/1.0", fetcher=fetcher)
    asyncio.run(robots.fetch_robots("https://r.com/"))
    return robots


class TestRobotsParser:
    @pytest.mark.parametrize(
        "path, user_agent, allowed",
        [
            ("/", "MyBot/1.0", True),
            ("/private", "MyBot/1.0", False),
            ("/private/x", "MyBot/1.0", False),
            ("/private/public/x", "MyBot/1.0", True),  # longer Allow wins
            ("/admin", "MyBot/1.0", True),  # MyBot ignores the * group
            ("/private", "otherbot", False),  # same group as MyBot
            ("/private", "OtherBot/2.0 (+https://o.com)", False),
            ("/admin", "*", False),
            ("/admin/users", "SomeBot/1.0", False),  # unknown bot -> *
            ("/ignored", "*", True),
            ("/docs/a.pdf", "*", False),  # * and $
            ("/docs/a.pdf?download=1", "*", True),  # $ = end of URL
            ("/search?q=python", "*", False),  # query string is checked
            ("/search", "*", True),
            ("/tmp/1/cache", "*", False),
            ("/robots.txt", "*", True),
        ],
    )
    def test_can_fetch(self, path, user_agent, allowed):
        robots = load_robots()
        assert robots.can_fetch("https://r.com" + path, user_agent) is allowed

    def test_name_match_is_case_insensitive(self):
        robots = load_robots()
        assert not robots.can_fetch("https://r.com/private", "MYBOT")
        assert robots.can_fetch("https://r.com/admin", "mybot/3.0")

    @pytest.mark.parametrize(
        "user_agent, delay",
        [("MyBot/1.0", 2.0), ("*", 1.0), ("Unknown", 1.0)],
    )
    def test_crawl_delay(self, user_agent, delay):
        robots = load_robots()
        assert robots.get_crawl_delay(user_agent, "https://r.com/") == delay

    def test_no_crawl_delay_is_zero(self):
        robots = load_robots(text="User-agent: *\nDisallow: /x\n")
        assert robots.get_crawl_delay() == 0.0

    def test_parsed_result(self):
        result = asyncio.run(load_robots().fetch_robots("https://r.com/page"))
        assert result["robots_url"] == "https://r.com/robots.txt"
        assert result["status"] == 200
        assert result["mode"] == "parsed"
        assert [g["user_agents"] for g in result["groups"]] == [
            ["mybot", "otherbot"],
            ["*"],
        ]

    def test_empty_disallow_allows_everything(self):
        robots = load_robots(text="User-agent: *\nDisallow:\n")
        assert robots.can_fetch("https://r.com/anything")

    def test_missing_robots_allows_everything(self):
        robots = load_robots(status=404, text="Not found")
        assert robots.can_fetch("https://r.com/admin")

    @pytest.mark.parametrize("status", [429, 500, 503])
    def test_server_error_disallows_everything(self, status):
        robots = load_robots(status=status)
        assert not robots.can_fetch("https://r.com/")

    def test_network_error_disallows_everything(self, caplog):
        async def fetcher(url):
            raise aiohttp.ClientConnectionError("refused")

        robots = RobotsParser(fetcher=fetcher)
        with caplog.at_level(logging.WARNING):
            asyncio.run(robots.fetch_robots("https://r.com/"))
        assert not robots.can_fetch("https://r.com/")
        assert "disallow all" in caplog.text

    def test_downloaded_once_per_site(self):
        calls = Counter()

        async def fetcher(url):
            calls[url] += 1
            await asyncio.sleep(0.01)
            return 200, ROBOTS_TXT

        async def scenario():
            robots = RobotsParser(fetcher=fetcher)
            urls = [f"https://a.com/{i}" for i in range(10)]
            urls += [f"https://b.com/{i}" for i in range(10)]
            await asyncio.gather(*(robots.fetch_robots(url) for url in urls))
            await robots.fetch_robots("https://a.com/later")

        asyncio.run(scenario())
        assert calls == {
            "https://a.com/robots.txt": 1,
            "https://b.com/robots.txt": 1,
        }

    def test_can_fetch_needs_fetch_robots_first(self):
        with pytest.raises(LookupError):
            RobotsParser().can_fetch("https://r.com/")

    def test_crawl_delay_needs_url_for_several_sites(self):
        async def fetcher(url):
            return 200, ROBOTS_TXT

        async def scenario():
            robots = RobotsParser(fetcher=fetcher)
            await robots.fetch_robots("https://a.com/")
            await robots.fetch_robots("https://b.com/")
            return robots

        robots = asyncio.run(scenario())
        with pytest.raises(ValueError):
            robots.get_crawl_delay()
        assert robots.get_crawl_delay("*", "https://b.com/") == 1.0


ROBOTS_SITE = {
    "https://s.com/": page("/public", "/private/1", "/private/open", "/mobile"),
    "https://s.com/public": page(),
    "https://s.com/private/1": page(),
    "https://s.com/private/open": page(),
    "https://s.com/mobile": page(),
}

ROBOTS_SITE_RULES = """
User-agent: *
Disallow: /private
Allow: /private/open

User-agent: AsyncCrawler-Mobile
Disallow: /mobile
"""


def run_polite_crawl(
    site: dict[str, str],
    robots_txt: str | None = None,
    start_urls=("https://s.com/",),
    crawl_kwargs: dict | None = None,
    fetch=None,
    **crawler_kwargs,
):
    """Crawl a fake site with day 4 settings.

    robots_txt=None means respect_robots=False. fetch(url) may replace the
    fake download. Returns (crawler, results, [(url, user_agent, time)]).
    """
    crawler_kwargs.setdefault("max_concurrent", 3)
    crawler = AsyncCrawler(respect_robots=robots_txt is not None, **crawler_kwargs)
    if robots_txt is not None:

        async def robots_fetcher(url):
            return 200, robots_txt

        crawler.robots = RobotsParser(crawler.user_agent, fetcher=robots_fetcher)

    fetched = []

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        fetched.append((url, user_agent, time.monotonic()))
        await asyncio.sleep(0)
        if fetch is not None:
            return response(await fetch(url))
        if url not in site:
            raise aiohttp.ClientResponseError(None, (), status=404)
        return response(site[url])

    crawler.fetch_url = fake_fetch_url

    async def scenario():
        try:
            return await crawler.crawl(
                list(start_urls), **{"progress_interval": None, **(crawl_kwargs or {})}
            )
        finally:
            await crawler.close()

    return crawler, asyncio.run(scenario()), fetched


def fetched_paths(fetched) -> set[str]:
    return {url.removeprefix("https://s.com") for url, _, _ in fetched}


class TestRobotsBlocking:
    def test_forbidden_urls_are_not_downloaded(self):
        crawler, results, fetched = run_polite_crawl(ROBOTS_SITE, ROBOTS_SITE_RULES)
        assert fetched_paths(fetched) == {
            "/",
            "/public",
            "/private/open",
            "/mobile",
        }
        assert set(crawler.blocked_urls) == {"https://s.com/private/1"}
        assert "https://s.com/private/1" not in results

    def test_blocked_urls_are_counted_and_logged(self, caplog):
        with caplog.at_level(logging.INFO, logger="main"):
            crawler, _, _ = run_polite_crawl(ROBOTS_SITE, ROBOTS_SITE_RULES)
        assert crawler.blocked_urls == {"https://s.com/private/1": "AsyncCrawler/1.0"}
        assert crawler.get_crawl_stats()["blocked"] == 1
        assert "Blocked by robots.txt" in caplog.text
        assert "https://s.com/private/1" in caplog.text

    def test_blocked_urls_do_not_count_towards_max_pages(self):
        # 4 allowed pages + 1 blocked: max_pages=4 still gets all 4
        _, results, _ = run_polite_crawl(
            ROBOTS_SITE, ROBOTS_SITE_RULES, crawl_kwargs={"max_pages": 4}
        )
        assert len(results) == 4

    def test_robots_ignored_when_disabled(self):
        crawler, results, _ = run_polite_crawl(ROBOTS_SITE)
        assert len(results) == 5
        assert crawler.blocked_urls == {}

    def test_rules_for_own_user_agent(self):
        crawler, _, fetched = run_polite_crawl(
            ROBOTS_SITE, ROBOTS_SITE_RULES, user_agent="AsyncCrawler-Mobile/1.0"
        )
        # The Mobile group replaces "*": /private is allowed, /mobile is not
        assert set(crawler.blocked_urls) == {"https://s.com/mobile"}
        assert "/private/1" in fetched_paths(fetched)
        assert {ua for _, ua, _ in fetched} == {"AsyncCrawler-Mobile/1.0"}

    def test_rotation_checks_the_user_agent_of_each_request(self):
        user_agents = ["AsyncCrawler/1.0", "AsyncCrawler-Mobile/1.0"]
        crawler, _, fetched = run_polite_crawl(
            ROBOTS_SITE,
            ROBOTS_SITE_RULES,
            rotate_user_agents=True,
            user_agents=user_agents,
        )
        assert {ua for _, ua, _ in fetched} == set(user_agents)
        for url, user_agent, _ in fetched:
            assert crawler.robots.can_fetch(url, user_agent)
        for url, user_agent in crawler.blocked_urls.items():
            assert not crawler.robots.can_fetch(url, user_agent)

    def test_rotation_is_off_by_default(self):
        _, _, fetched = run_polite_crawl(ROBOTS_SITE, user_agent="MyBot/1.0")
        assert {ua for _, ua, _ in fetched} == {"MyBot/1.0"}

    def test_unavailable_robots_blocks_the_site(self):
        crawler = AsyncCrawler(respect_robots=True)

        async def robots_fetcher(url):
            return 503, ""

        crawler.robots = RobotsParser(fetcher=robots_fetcher)

        async def fake_fetch_url(url, user_agent=None, timeout=None):
            raise AssertionError("must not download anything")

        crawler.fetch_url = fake_fetch_url

        async def scenario():
            try:
                return await crawler.crawl(["https://s.com/"], progress_interval=None)
            finally:
                await crawler.close()

        assert asyncio.run(scenario()) == {}
        assert list(crawler.blocked_urls) == ["https://s.com/"]


# / -> /1 -> /2 -> /3 on two sites
TWO_CHAINS = {
    f"https://{host}/{path}": page(f"/{int(path or 0) + 1}" if path != "3" else "")
    for host in ("a.com", "b.com")
    for path in ("", "1", "2", "3")
}


def times_by_domain(fetched) -> dict[str, list[float]]:
    result = {}
    for url, _, moment in fetched:
        result.setdefault(url.split("/")[2], []).append(moment)
    return result


class TestCrawlerDelays:
    def test_min_delay_between_requests(self):
        _, results, fetched = run_polite_crawl(CHAIN_SITE, min_delay=0.1)
        assert len(results) == 4  # max_depth=3: /, /1, /2, /3
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps([t for *_, t in fetched]))

    def test_requests_per_second_per_domain(self):
        _, results, fetched = run_polite_crawl(
            TWO_CHAINS,
            start_urls=["https://a.com/", "https://b.com/"],
            requests_per_second=10,
        )
        assert len(results) == 8
        for moments in times_by_domain(fetched).values():
            assert all(gap >= 0.1 - TOLERANCE for gap in gaps(moments))
        # The two sites are crawled in parallel: ~0.3 s, not ~0.7 s
        all_times = [t for *_, t in fetched]
        assert max(all_times) - min(all_times) < 0.5

    def test_crawl_delay_from_robots(self):
        _, _, fetched = run_polite_crawl(
            CHAIN_SITE, "User-agent: *\nCrawl-delay: 0.1\n", max_depth=2
        )
        assert len(fetched) == 3
        assert all(gap >= 0.1 - TOLERANCE for gap in gaps([t for *_, t in fetched]))

    def test_jitter_keeps_minimum_delay(self):
        _, _, fetched = run_polite_crawl(
            CHAIN_SITE, min_delay=0.05, jitter=0.05, max_depth=3
        )
        assert all(gap >= 0.05 - TOLERANCE for gap in gaps([t for *_, t in fetched]))


class TestMonitoring:
    def test_delay_stats(self):
        crawler, _, fetched = run_polite_crawl(CHAIN_SITE, min_delay=0.1)
        stats = crawler.get_crawl_stats()
        assert stats["requests"] == len(fetched) == 4
        assert stats["min_interval"] >= 0.1 - TOLERANCE
        assert stats["avg_interval"] >= stats["min_interval"]
        assert stats["avg_wait"] > 0
        assert stats["avg_rps"] > 0
        assert stats["current_rps"] > 0

    def test_progress_shows_blocked(self, capsys):
        run_polite_crawl(
            ROBOTS_SITE, ROBOTS_SITE_RULES, crawl_kwargs={"progress_interval": 0.01}
        )
        last = capsys.readouterr().err.splitlines()[-1]
        assert "blocked 1" in last
        assert "100%" in last

    def test_monitor_without_requests(self):
        stats = RequestMonitor().get_stats()
        assert stats["requests"] == 0
        assert stats["avg_interval"] is None
        assert stats["avg_wait"] == 0.0

    def test_current_rps_uses_recent_requests_only(self, monkeypatch):
        import utils

        now = [100.0]
        monkeypatch.setattr(utils.time, "monotonic", lambda: now[0])
        monitor = RequestMonitor(window=5.0)
        for _ in range(10):
            monitor.record_request("a.com")  # 10 requests at t=100
        now[0] = 110.0
        monitor.record_request("a.com")  # only this one is recent
        assert monitor.current_rps() == pytest.approx(1 / 5.0)
        assert monitor.get_stats()["requests"] == 11


def http_error(status: int, headers: dict | None = None):
    return aiohttp.ClientResponseError(None, (), status=status, headers=headers)


def fast_retries(**kwargs) -> RetryStrategy:
    """RetryStrategy with tiny pauses, so tests run fast."""
    kwargs.setdefault("base_delay", 0.01)
    return RetryStrategy(**kwargs)


class TestCrawlerRetries:
    """AsyncCrawler + RetryStrategy (day 5, item 4)."""

    def test_temporary_error_is_retried(self):
        answers = [http_error(503), asyncio.TimeoutError(), page()]

        async def fetch(url):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        crawler, results, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries()
        )
        assert list(results) == ["https://s.com/"]
        assert len(fetched) == 3
        assert crawler.get_crawl_stats()["retries"] == 2
        assert crawler.error_details == {}

    def test_not_found_is_not_retried(self):
        crawler, _, fetched = run_polite_crawl({}, retry_strategy=fast_retries())
        assert len(fetched) == 1
        assert crawler.failed_urls == {"https://s.com/": "HTTP 404"}

    def test_gives_up_after_max_retries(self):
        async def fetch(url):
            raise http_error(503)

        crawler, _, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries(max_retries=2)
        )
        assert len(fetched) == 3  # 1 try + 2 retries
        assert crawler.failed_urls == {"https://s.com/": "HTTP 503"}

    def test_error_details_are_saved(self):
        async def fetch(url):
            raise http_error(503)

        crawler, _, _ = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries(max_retries=2)
        )
        assert crawler.error_details == {
            "https://s.com/": {
                "type": "TransientError",
                "message": "HTTP 503",
                "status": 503,
                "attempts": 3,
                "depth": 0,
                "cause": "ClientResponseError",
            }
        }

    def test_server_error_gets_fewer_retries(self):
        async def fetch(url):
            raise http_error(500)

        crawler, _, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries()
        )
        assert len(fetched) == 2  # default policy: 1 retry for HTTP 500
        assert crawler.error_details["https://s.com/"]["type"] == "ServerError"

    def test_waits_longer_after_each_error(self):
        async def fetch(url):
            raise http_error(503)

        _, _, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries(base_delay=0.05)
        )
        # 0.05, 0.1, 0.2 s
        for gap, expected in zip(gaps([t for *_, t in fetched]), [0.05, 0.1, 0.2]):
            assert gap >= expected - TOLERANCE

    def test_retry_goes_through_rate_limiter(self):
        answers = [http_error(503), page()]

        async def fetch(url):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        _, _, fetched = run_polite_crawl(
            {}, fetch=fetch, min_delay=0.2, retry_strategy=fast_retries()
        )
        # backoff is 0.01 s, but the domain allows a request every 0.2 s
        assert gaps([t for *_, t in fetched])[0] >= 0.2 - TOLERANCE

    def test_unknown_error_is_not_retried(self):
        async def fetch(url):
            raise ValueError("bug")

        crawler, _, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries()
        )
        assert len(fetched) == 1
        assert crawler.failed_urls == {"https://s.com/": "ValueError: bug"}
        assert crawler.error_details["https://s.com/"]["cause"] is None


# --- Day 5: errors, retries, timeouts, circuit breaker ----------------------


@pytest.fixture
def sleeps(monkeypatch):
    """Pauses of RetryStrategy are recorded instead of waited for."""
    import utils as retry

    recorded = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds):
        recorded.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(retry.asyncio, "sleep", fake_sleep)
    return recorded


def scripted(*answers):
    """Async fetch(url) that returns or raises the answers in turn.

    The last answer repeats. Exception classes (or factories) are called
    to get a fresh exception for every attempt.
    """
    calls = []

    async def fetch(url):
        calls.append(url)
        answer = answers[min(len(calls), len(answers)) - 1]
        if callable(answer):
            answer = answer()
        if isinstance(answer, BaseException):
            raise answer
        return answer

    return fetch, calls


def run_strategy(strategy: RetryStrategy, fetch, url: str = "https://a.com/"):
    return asyncio.run(strategy.execute_with_retry(fetch, url))


def e503():
    return http_error(503)


class TestErrorClassification:
    @pytest.mark.parametrize(
        "status, error_type",
        [
            (400, PermanentError),
            (401, PermanentError),
            (403, PermanentError),
            (404, PermanentError),
            (410, PermanentError),
            (408, TransientError),
            (429, RateLimitError),
            (500, ServerError),
            (502, TransientError),
            (503, TransientError),
            (504, TransientError),
            (599, TransientError),  # unknown 5xx: temporary
        ],
    )
    def test_http_status(self, status, error_type):
        error = classify_error(http_error(status), "https://a.com/")
        assert type(error) is error_type
        assert error.status == status
        assert error.url == "https://a.com/"
        assert str(error) == f"HTTP {status}"

    @pytest.mark.parametrize(
        "raw",
        [
            asyncio.TimeoutError(),
            aiohttp.ServerTimeoutError("read timeout"),
            aiohttp.ConnectionTimeoutError("connect timeout"),
        ],
    )
    def test_timeouts(self, raw):
        error = classify_error(raw)
        assert type(error) is RequestTimeoutError
        assert isinstance(error, TransientError)

    @pytest.mark.parametrize(
        "raw",
        [
            aiohttp.ClientConnectionError("refused"),
            aiohttp.ServerDisconnectedError(),
            ConnectionRefusedError(),
        ],
    )
    def test_network_errors(self, raw):
        assert type(classify_error(raw)) is NetworkError

    def test_decode_error_is_parse_error(self):
        raw = UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")
        assert type(classify_error(raw)) is ParseError

    def test_unknown_error_is_not_classified(self):
        assert classify_error(ValueError("bug")) is None

    def test_retry_after_seconds(self):
        error = classify_error(http_error(429, {"Retry-After": "7"}))
        assert error.retry_after == 7.0

    def test_retry_after_date_is_ignored(self):
        headers = {"Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}
        assert classify_error(http_error(503, headers)).retry_after is None

    def test_own_error_passes_through(self):
        error = PermanentError("HTTP 404", status=404)
        assert classify_error(error, "https://a.com/") is error
        assert error.url == "https://a.com/"

    @pytest.mark.parametrize(
        "error, text",
        [
            (PermanentError("HTTP 404"), "HTTP 404"),
            (ValueError("bad"), "ValueError: bad"),
            (asyncio.TimeoutError(), "TimeoutError"),
        ],
    )
    def test_describe_error(self, error, text):
        assert describe_error(error) == text


class TestRetryStrategy:
    def test_timeout_is_retried(self, sleeps):
        fetch, calls = scripted(asyncio.TimeoutError, "ok")
        assert run_strategy(RetryStrategy(), fetch) == "ok"
        assert len(calls) == 2
        assert sleeps == [1.0]

    def test_503_is_retried(self, sleeps):
        fetch, calls = scripted(e503, e503, "ok")
        assert run_strategy(RetryStrategy(), fetch) == "ok"
        assert len(calls) == 3
        assert sleeps == [1.0, 2.0]

    @pytest.mark.parametrize("status", [401, 403, 404])
    def test_permanent_error_is_not_retried(self, sleeps, status):
        fetch, calls = scripted(lambda: http_error(status))
        with pytest.raises(PermanentError) as info:
            run_strategy(RetryStrategy(), fetch)
        assert len(calls) == 1
        assert sleeps == []
        # the original aiohttp error is kept
        assert isinstance(info.value.__cause__, aiohttp.ClientResponseError)

    def test_gives_up_after_max_retries(self, sleeps):
        fetch, calls = scripted(e503)
        with pytest.raises(TransientError):
            run_strategy(RetryStrategy(max_retries=3), fetch)
        assert len(calls) == 4  # 1 try + 3 retries

    def test_exponential_backoff(self, sleeps):
        fetch, _ = scripted(e503)
        strategy = RetryStrategy(
            max_retries=5, backoff_factor=3.0, base_delay=0.5, max_delay=10.0
        )
        with pytest.raises(TransientError):
            run_strategy(strategy, fetch)
        assert sleeps == [0.5, 1.5, 4.5, 10.0, 10.0]  # capped by max_delay

    def test_500_gets_one_retry(self, sleeps):
        fetch, calls = scripted(lambda: http_error(500))
        with pytest.raises(ServerError):
            run_strategy(RetryStrategy(), fetch)
        assert len(calls) == 2

    def test_429_gets_longer_pauses(self, sleeps):
        fetch, _ = scripted(lambda: http_error(429))
        with pytest.raises(RateLimitError):
            run_strategy(RetryStrategy(), fetch)
        assert sleeps == [5.0, 10.0, 20.0]

    def test_retry_after_is_honoured(self, sleeps):
        fetch, _ = scripted(lambda: http_error(429, {"Retry-After": "12"}), "ok")
        assert run_strategy(RetryStrategy(), fetch) == "ok"
        assert sleeps == [12.0]

    def test_retry_after_is_capped(self):
        strategy = RetryStrategy(max_delay=30.0)
        huge = classify_error(http_error(429, {"Retry-After": "3600"}))
        assert strategy.get_delay(huge, 0) == 30.0

    def test_network_error_is_retried(self, sleeps):
        fetch, calls = scripted(lambda: aiohttp.ClientConnectionError("refused"))
        with pytest.raises(NetworkError):
            run_strategy(RetryStrategy(), fetch)
        assert len(calls) == 3  # default policy: 2 retries

    def test_retries_are_counted_per_error_type(self, sleeps):
        # 3 retries for 503 and timeouts, and 1 for 500, so 5 attempts work
        fetch, calls = scripted(e503, e503, lambda: http_error(500), e503, "ok")
        assert run_strategy(RetryStrategy(), fetch) == "ok"
        assert len(calls) == 5
        assert sleeps == [1.0, 2.0, 1.0, 4.0]

    def test_custom_retry_on(self, sleeps):
        fetch, calls = scripted(e503)
        with pytest.raises(TransientError):
            run_strategy(RetryStrategy(retry_on=[NetworkError]), fetch)
        assert len(calls) == 1

    def test_same_settings_without_policies(self, sleeps):
        fetch, calls = scripted(*[lambda: http_error(500)] * 3, "ok")
        assert run_strategy(RetryStrategy(policies={}), fetch) == "ok"
        assert len(calls) == 4

    def test_policy_of_parent_type_is_used(self):
        strategy = RetryStrategy(
            policies={TransientError: RetryPolicy(max_retries=1, base_delay=3.0)}
        )
        timeout = classify_error(asyncio.TimeoutError())
        assert strategy.max_retries_for(timeout) == 1
        assert strategy.get_delay(timeout, 0) == 3.0
        assert strategy.max_retries_for(classify_error(http_error(404))) == 3

    def test_unknown_error_is_raised_unchanged(self, sleeps):
        fetch, calls = scripted(lambda: KeyError("bug"))
        with pytest.raises(KeyError):
            run_strategy(RetryStrategy(), fetch)
        assert len(calls) == 1

    def test_coroutine_object_is_rejected(self):
        async def fetch(url):
            return "ok"

        coroutine = fetch("https://a.com/")
        with pytest.raises(TypeError):
            run_strategy(RetryStrategy(), coroutine)
        coroutine.close()

    def test_task_example_with_crawler_fetch_url(self, sleeps):
        crawler = AsyncCrawler()
        crawler.fetch_url, calls = scripted(asyncio.TimeoutError, e503, "<html/>")
        retry_strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
        )
        result = asyncio.run(
            retry_strategy.execute_with_retry(crawler.fetch_url, "https://e.com")
        )
        assert result == "<html/>"
        assert len(calls) == 3

    def test_attempts_are_logged(self, sleeps, caplog):
        fetch, _ = scripted(e503, "ok")
        with caplog.at_level(logging.INFO, logger="utils"):
            run_strategy(RetryStrategy(), fetch, "https://a.com/x")
        assert (
            "TransientError on https://a.com/x (attempt 1): HTTP 503 "
            "-> retry 1/3 in 1.0 s" in caplog.text
        )
        assert "Result for https://a.com/x: success after 1 retry" in caplog.text

    def test_final_failure_is_logged(self, sleeps, caplog):
        fetch, _ = scripted(lambda: http_error(404))
        with caplog.at_level(logging.WARNING, logger="utils"):
            with pytest.raises(PermanentError):
                run_strategy(RetryStrategy(), fetch, "https://a.com/x")
        assert (
            "Result for https://a.com/x: failure, PermanentError (HTTP 404), "
            "not retryable (1 attempt" in caplog.text
        )

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"max_retries": -1},
            {"backoff_factor": 0.5},
            {"base_delay": -1},
            {"max_delay": -1},
        ],
    )
    def test_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            RetryStrategy(**kwargs)

    def test_raw_error_types_are_rejected(self):
        with pytest.raises(TypeError):
            RetryStrategy(retry_on=[TimeoutError])
        with pytest.raises(TypeError):
            RetryStrategy(policies={TimeoutError: RetryPolicy()})
        with pytest.raises(ValueError):
            RetryPolicy(max_retries=-1)


class TestRetryStats:
    def test_counts(self, sleeps):
        strategy = RetryStrategy()

        async def scenario():
            cases = [
                ("https://a.com/flaky", scripted(e503, e503, "ok")[0]),
                ("https://a.com/404", scripted(lambda: http_error(404))[0]),
                ("https://a.com/down", scripted(e503)[0]),
                ("https://a.com/bug", scripted(lambda: KeyError("bug"))[0]),
            ]
            for url, fetch in cases:
                try:
                    await strategy.execute_with_retry(fetch, url)
                except Exception:
                    pass

        asyncio.run(scenario())
        stats = strategy.stats.as_dict()
        assert stats["calls"] == 4
        assert stats["succeeded"] == 1
        assert stats["failed"] == 3
        assert stats["succeeded_after_retry"] == 1
        assert stats["errors_by_type"] == {
            "TransientError": 2 + 4,
            "PermanentError": 1,
            "KeyError": 1,
        }
        assert stats["retries"] == 2 + 3
        assert stats["permanent_errors"] == {"https://a.com/404": "HTTP 404"}

    def test_average_retry_time(self):
        fetch, _ = scripted(e503, e503, "ok")
        strategy = RetryStrategy(base_delay=0.05)
        run_strategy(strategy, fetch)
        # pauses are 0.05 and 0.1 s, the attempts themselves take ~0 s
        assert strategy.stats.as_dict()["avg_retry_time"] == pytest.approx(
            0.075, abs=TOLERANCE
        )

    def test_no_retries_no_average(self):
        fetch, _ = scripted("ok")
        strategy = RetryStrategy()
        run_strategy(strategy, fetch)
        assert strategy.stats.as_dict()["avg_retry_time"] is None

    def test_reset(self, sleeps):
        fetch, _ = scripted(e503, "ok")
        strategy = RetryStrategy()
        run_strategy(strategy, fetch)
        strategy.reset_stats()
        assert strategy.stats.as_dict()["calls"] == 0

    def test_crawler_error_stats(self):
        site = {
            "https://s.com/": page("/flaky", "/missing", "/down"),
            "https://s.com/flaky": page(),
        }
        flaky, _ = scripted(e503, site["https://s.com/flaky"])
        down, _ = scripted(e503)

        async def fetch(url):
            if url.endswith("/flaky"):
                return await flaky(url)
            if url.endswith("/down"):
                return await down(url)
            if url in site:
                return site[url]
            raise http_error(404)

        crawler, results, _ = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries(max_retries=2)
        )
        stats = crawler.get_error_stats()
        assert set(results) == {"https://s.com/", "https://s.com/flaky"}
        assert stats["succeeded_after_retry"] == 1
        assert stats["permanent_errors"] == {"https://s.com/missing": "HTTP 404"}
        assert stats["failed_by_type"] == {"PermanentError": 1, "TransientError": 1}
        assert stats["errors_by_type"] == {"TransientError": 1 + 3, "PermanentError": 1}
        assert crawler.get_crawl_stats()["retries"] == 1 + 2

    def test_stats_are_reset_by_each_crawl(self):
        strategy = fast_retries()
        for _ in range(2):
            crawler, _, _ = run_polite_crawl(CHAIN_SITE, retry_strategy=strategy)
            assert crawler.get_error_stats()["calls"] == 4  # not 8


class TestTimeouts:
    def test_timeouts_grow_with_attempts(self):
        crawler = AsyncCrawler(
            total_timeout=10, connect_timeout=2, read_timeout=4, timeout_growth=2
        )
        timeouts = [crawler._make_timeout(attempt) for attempt in (1, 2, 3)]
        assert [t.total for t in timeouts] == [10, 20, 40]
        assert [t.connect for t in timeouts] == [2, 4, 8]
        assert [t.sock_read for t in timeouts] == [4, 8, 16]

    def test_no_limit_stays_no_limit(self):
        crawler = AsyncCrawler(total_timeout=None, timeout_growth=2)
        assert crawler._make_timeout(3).total is None

    def test_retries_get_longer_timeouts(self):
        crawler = AsyncCrawler(retry_strategy=fast_retries())
        totals = []
        answers, _ = scripted(asyncio.TimeoutError, asyncio.TimeoutError, page())

        async def fake_fetch_url(url, user_agent=None, timeout=None):
            totals.append(timeout.total)
            return response(await answers(url))

        crawler.fetch_url = fake_fetch_url
        results = asyncio.run(crawler.crawl(["https://s.com/"], progress_interval=None))
        assert list(results) == ["https://s.com/"]
        assert totals == [30.0, 45.0, 67.5]  # timeout_growth=1.5

    def test_timeout_error_in_crawl(self):
        async def fetch(url):
            raise asyncio.TimeoutError()

        crawler, _, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=fast_retries()
        )
        assert len(fetched) == 4
        details = crawler.error_details["https://s.com/"]
        assert details["type"] == "RequestTimeoutError"
        assert details["cause"] == "TimeoutError"

    @pytest.mark.parametrize(
        "kwargs",
        [{"total_timeout": 0}, {"read_timeout": -1}, {"timeout_growth": 0.5}],
    )
    def test_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            AsyncCrawler(**kwargs)


class TestRateLimitPause:
    def test_pause_holds_back_next_request(self):
        async def scenario():
            limiter = RateLimiter(requests_per_second=None)
            limiter.pause("a.com", 0.1)
            return await limiter.acquire("a.com")

        assert asyncio.run(scenario()) >= 0.1 - TOLERANCE

    def test_429_slows_down_the_whole_domain(self):
        site = {"https://s.com/": page(*[f"/{i}" for i in range(6)])}
        site.update({f"https://s.com/{i}": page() for i in range(6)})
        got_429 = []

        async def fetch(url):
            await asyncio.sleep(0.02)
            if url.endswith("/1") and not got_429:
                got_429.append(time.monotonic())
                raise http_error(429)
            return site[url]

        strategy = fast_retries(policies={RateLimitError: RetryPolicy(base_delay=0.2)})
        _, results, fetched = run_polite_crawl(
            {}, fetch=fetch, retry_strategy=strategy, max_concurrent=2
        )
        assert len(results) == 7
        pause_end = got_429[0] + 0.2 - TOLERANCE
        started_later = [t for *_, t in fetched if t > got_429[0]]
        assert len(started_later) >= 3  # the other pages came after the 429
        # Only a request of the other worker that had already reserved its
        # rate limiter slot before the 429 may go before the pause ends.
        assert sum(t < pause_end for t in started_later) <= 1


async def breaker_request(breaker: CircuitBreaker, domain: str, error=None):
    """One request through the breaker that ends with `error` (or success)."""
    try:
        async with breaker.request(domain):
            if error is not None:
                raise error
    except Exception:
        pass


def breaker_after(*errors, **settings) -> CircuitBreaker:
    """A breaker that has seen requests to d.com ending with `errors`."""
    breaker = CircuitBreaker(**settings)

    async def scenario():
        for error in errors:
            await breaker_request(breaker, "d.com", error)

    asyncio.run(scenario())
    return breaker


class TestCircuitBreaker:
    def test_opens_after_too_many_failures(self):
        breaker = breaker_after(
            e503(), None, e503(), None, failure_rate=0.5, window=4, min_requests=4
        )
        assert breaker.get_stats()["d.com"] == {"state": "open", "times_opened": 1}

    def test_waits_for_min_requests(self):
        breaker = breaker_after(e503(), e503(), window=10, min_requests=3)
        assert breaker.get_stats()["d.com"]["state"] == "closed"

    def test_not_found_is_not_a_failure(self):
        breaker = breaker_after(*[http_error(404)] * 5, window=5, min_requests=5)
        assert breaker.get_stats()["d.com"]["state"] == "closed"

    def test_bugs_are_ignored(self):
        breaker = breaker_after(*[KeyError("bug")] * 5, window=5, min_requests=5)
        assert breaker.get_stats()["d.com"]["state"] == "closed"

    def test_other_domains_are_not_blocked(self):
        breaker = breaker_after(
            *[e503()] * 2, window=2, min_requests=2, recovery_time=10
        )

        async def scenario():
            start = time.monotonic()
            await breaker_request(breaker, "other.com")
            return time.monotonic() - start

        assert asyncio.run(scenario()) < TOLERANCE

    def test_open_domain_waits_then_recovers(self):
        breaker = breaker_after(
            *[e503()] * 2, window=2, min_requests=2, recovery_time=0.1
        )

        async def scenario():
            start = time.monotonic()
            await breaker_request(breaker, "d.com")  # the trial, succeeds
            return time.monotonic() - start

        # the breaker was opened before the scenario, so ~0.1 s or a bit less
        assert asyncio.run(scenario()) > 0.05
        assert breaker.get_stats()["d.com"]["state"] == "closed"

    def test_half_open_lets_one_trial_through(self):
        breaker = breaker_after(
            *[e503()] * 2, window=2, min_requests=2, recovery_time=0.05
        )
        entered = []

        async def request(i):
            async with breaker.request("d.com"):
                entered.append(time.monotonic())
                await asyncio.sleep(0.05)

        async def scenario():
            await asyncio.gather(*(request(i) for i in range(3)))

        asyncio.run(scenario())
        first, *others = sorted(entered)
        # the others waited until the trial request finished
        assert all(moment >= first + 0.05 - TOLERANCE for moment in others)
        assert breaker.get_stats()["d.com"]["state"] == "closed"

    def test_failed_trial_opens_again(self):
        breaker = breaker_after(
            *[e503()] * 3, window=2, min_requests=2, recovery_time=0.01
        )
        assert breaker.get_stats()["d.com"] == {"state": "open", "times_opened": 2}

    def test_old_request_does_not_decide_the_trial(self):
        breaker = CircuitBreaker(window=2, min_requests=2, recovery_time=0.05)

        async def scenario():
            old_may_end = asyncio.Event()

            async def old_request():  # sent while the domain was closed
                async with breaker.request("d.com"):
                    await old_may_end.wait()
                    raise e503()

            old = asyncio.create_task(old_request())
            await asyncio.sleep(0)
            for _ in range(2):
                await breaker_request(breaker, "d.com", e503())  # -> open
            async with breaker.request("d.com"):  # the trial
                old_may_end.set()
                await asyncio.sleep(0.01)  # the old request fails meanwhile
            with pytest.raises(aiohttp.ClientResponseError):
                await old

        asyncio.run(scenario())
        assert breaker.get_stats()["d.com"] == {"state": "closed", "times_opened": 1}

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"failure_rate": 0},
            {"failure_rate": 1.5},
            {"window": 0},
            {"window": 5, "min_requests": 6},
            {"recovery_time": -1},
        ],
    )
    def test_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            CircuitBreaker(**kwargs)

    def test_crawler_blocks_only_the_failing_domain(self):
        site = {
            "https://good.com/": page(*[f"/{i}" for i in range(4)]),
            **{f"https://good.com/{i}": page() for i in range(4)},
        }

        async def fetch(url):
            if "bad.com" in url:
                raise e503()
            return site[url]

        breaker = CircuitBreaker(window=3, min_requests=3, recovery_time=0.05)
        crawler, results, _ = run_polite_crawl(
            {},
            start_urls=["https://bad.com/", "https://good.com/"],
            fetch=fetch,
            retry_strategy=fast_retries(),
            circuit_breaker=breaker,
        )
        assert set(results) == set(site)
        assert set(crawler.failed_urls) == {"https://bad.com/"}
        assert crawler.get_error_stats()["circuits_opened"] >= 1


# --- Day 6: status code and content type ---------------------------------------


async def fetch_from_local_server(handler):
    """Run fetch_url against an aiohttp server on localhost."""
    from aiohttp import web

    app = web.Application()
    app.router.add_get("/", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    crawler = AsyncCrawler()
    try:
        return await crawler.fetch_url(f"http://127.0.0.1:{port}/")
    finally:
        await crawler.close()
        await runner.cleanup()


class TestFetchResponse:
    def test_fetch_url_returns_status_and_content_type(self):
        from aiohttp import web

        async def handler(request):
            return web.Response(
                text="<html>ok</html>",
                status=203,
                content_type="text/html",
                charset="utf-8",
            )

        html, status, content_type = asyncio.run(fetch_from_local_server(handler))
        assert html == "<html>ok</html>"
        assert status == 203
        assert content_type == "text/html"  # without "; charset=utf-8"

    def test_error_status_still_raises(self):
        from aiohttp import web

        async def handler(request):
            return web.Response(status=404)

        with pytest.raises(aiohttp.ClientResponseError):
            asyncio.run(fetch_from_local_server(handler))

    def test_crawl_puts_them_into_the_page(self):
        crawler = AsyncCrawler(max_depth=0)

        async def fake_fetch_url(url, user_agent=None, timeout=None):
            return response(page(), 200, "application/xhtml+xml")

        crawler.fetch_url = fake_fetch_url
        results = asyncio.run(crawler.crawl(["https://s.com/"], progress_interval=None))
        result = results["https://s.com/"]
        assert result["status_code"] == 200
        assert result["content_type"] == "application/xhtml+xml"


class TestArgumentRanges:
    @pytest.mark.parametrize(
        "options, message",
        [
            ({"max_depth": -1}, "max_depth"),
            ({"parse_workers": -1}, "parse_workers"),
            ({"proxies": ["socks5://p:1080"]}, "proxy"),
        ],
    )
    def test_constructor(self, options, message):
        with pytest.raises(ValueError, match=message):
            AsyncCrawler(**options)

    @pytest.mark.parametrize(
        "options, message",
        [
            ({"max_pages": 0}, "max_pages"),
            ({"max_pages": -5}, "max_pages"),
            ({"progress_interval": 0}, "progress_interval"),
        ],
    )
    def test_crawl(self, options, message):
        async def scenario():
            crawler = AsyncCrawler()
            try:
                await crawler.crawl(["https://a.com/"], **options)
            finally:
                await crawler.close()

        with pytest.raises(ValueError, match=message):
            asyncio.run(scenario())
