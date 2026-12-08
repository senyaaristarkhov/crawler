"""Tests for HTMLParser, AsyncCrawler and CrawlerQueue.

All tests work offline: HTML is given as strings, and network calls
are replaced with stubs (a fake site is a dict {url: html}).
"""

import asyncio
import logging
from collections import Counter

import aiohttp
import pytest
from bs4 import BeautifulSoup

from main import AsyncCrawler, HTMLParser
from utils import CrawlerQueue, SemaphoreManager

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
        assert parser.extract_links(soup, BASE_URL) == [
            "https://site.com/page"
        ]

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


# --- Integration with AsyncCrawler -------------------------------------------


class TestFetchAndParse:
    def test_returns_parsed_page(self, monkeypatch):
        crawler = AsyncCrawler()

        async def fake_fetch_url(url):
            return VALID_HTML

        monkeypatch.setattr(crawler, "fetch_url", fake_fetch_url)
        result = asyncio.run(crawler.fetch_and_parse(BASE_URL))

        assert result["url"] == BASE_URL
        assert result["title"] == "Test Page"
        assert "https://site.com/about" in result["links"]


# --- Day 3: helpers ----------------------------------------------------------


def page(*links: str) -> str:
    """HTML page that contains only the given links."""
    anchors = "".join(f"<a href='{link}'>link</a>" for link in links)
    return f"<html><body>{anchors}</body></html>"


def run_crawl(site: dict[str, str], start_urls: list[str], **crawl_kwargs):
    """Crawl a fake site; return (crawler, results, fetch counts per URL).

    URLs missing from `site` answer with HTTP 404.
    """
    max_depth = crawl_kwargs.pop("max_depth", 3)
    crawler = AsyncCrawler(max_concurrent=3, max_depth=max_depth)
    fetches = Counter()

    async def fake_fetch_url(url):
        fetches[url] += 1
        await asyncio.sleep(0)  # let other workers run, like real I/O
        if url not in site:
            raise aiohttp.ClientResponseError(None, (), status=404)
        return site[url]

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
        crawler, results, fetches = run_crawl(
            site, ["https://s.com/"], max_pages=5
        )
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
        assert "https://other.com/page" not in crawled_paths(
            same_domain_only=True
        )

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
        paths = crawled_paths(
            same_domain_only=True, exclude_patterns=[r"/login"]
        )
        assert "/login" not in paths
        assert "/about" in paths

    def test_include_patterns(self):
        paths = crawled_paths(
            same_domain_only=True, include_patterns=[r"/blog/"]
        )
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
        paths = crawled_paths(
            same_domain_only=True, exclude_patterns=r"/login"
        )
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
        crawler = AsyncCrawler(
            max_concurrent=10, max_depth=1, max_per_domain=2
        )
        active = peak = 0

        async def fake_fetch_url(url):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1
            return site[url]

        crawler.fetch_url = fake_fetch_url
        results = asyncio.run(
            crawler.crawl(["https://s.com/"], progress_interval=None)
        )
        assert len(results) == 13
        assert peak == 2  # 10 workers, but only 2 requests to s.com at once
