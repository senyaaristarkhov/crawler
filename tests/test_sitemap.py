"""Day 7, item 1: sitemap.xml."""

import asyncio
import gzip

import aiohttp
import pytest
from aiohttp import web
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from main import AsyncCrawler
from utils import RetryStrategy
from utils import INDEX, URLSET, SitemapParser
from utils import RobotsParser

NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'


def urlset(*urls: str, ns: str = NS) -> bytes:
    items = "".join(
        f"<url><loc>{url}</loc><lastmod>2026-01-01</lastmod></url>" for url in urls
    )
    return (
        f'<?xml version="1.0" encoding="UTF-8"?><urlset {ns}>{items}</urlset>'.encode()
    )


def index(*sitemaps: str) -> bytes:
    items = "".join(f"<sitemap><loc>{url}</loc></sitemap>" for url in sitemaps)
    return f'<?xml version="1.0"?><sitemapindex {NS}>{items}</sitemapindex>'.encode()


def not_found(url):
    """The error aiohttp raises for a 404 (with request_info, as real ones)."""
    info = aiohttp.RequestInfo(
        URL(url), "GET", CIMultiDictProxy(CIMultiDict()), URL(url)
    )
    return aiohttp.ClientResponseError(info, (), status=404, message="Not Found")


def fake_site(files: dict[str, bytes | Exception]):
    """fetcher(url) for SitemapParser; records the requested URLs."""
    requested = []

    async def fetcher(url):
        requested.append(url)
        answer = files.get(url) or not_found(url)
        if isinstance(answer, Exception):
            raise answer
        return answer

    return fetcher, requested


def fetch(files, url="https://s.com/sitemap.xml", **kwargs):
    fetcher, requested = fake_site(files)
    parser = SitemapParser(fetcher=fetcher, **kwargs)
    return asyncio.run(parser.fetch_sitemap(url)), parser, requested


# --- Parsing one file ----------------------------------------------------------


class TestParse:
    def test_urlset(self):
        kind, urls = SitemapParser.parse(urlset("https://s.com/a", "https://s.com/b"))
        assert kind == URLSET
        assert urls == ["https://s.com/a", "https://s.com/b"]

    def test_without_namespace(self):
        assert SitemapParser.parse(urlset("https://s.com/a", ns=""))[1] == [
            "https://s.com/a"
        ]

    def test_index(self):
        kind, urls = SitemapParser.parse(index("https://s.com/1.xml"))
        assert kind == INDEX and urls == ["https://s.com/1.xml"]

    def test_whitespace_and_empty_loc(self):
        data = f"<urlset {NS}><url><loc>\n  https://s.com/a \n</loc></url><url><loc/></url></urlset>"
        assert SitemapParser.parse(data.encode())[1] == ["https://s.com/a"]

    def test_escaped_ampersand(self):
        data = urlset("https://s.com/?a=1&amp;b=2")
        assert SitemapParser.parse(data)[1] == ["https://s.com/?a=1&b=2"]

    def test_gzip(self):
        kind, urls = SitemapParser.parse(gzip.compress(urlset("https://s.com/a")))
        assert kind == URLSET and urls == ["https://s.com/a"]

    def test_utf8_bom(self):
        assert SitemapParser.parse(b"\xef\xbb\xbf" + urlset("https://s.com/a"))[1] == [
            "https://s.com/a"
        ]

    def test_text_sitemap(self):
        data = b"https://s.com/a\r\n\r\n  https://s.com/b  \n"
        assert SitemapParser.parse(data) == (
            URLSET,
            ["https://s.com/a", "https://s.com/b"],
        )

    @pytest.mark.parametrize(
        "data", [b"<html><body>Not found</body></html>", b"<rss></rss>", b"<<<"]
    )
    def test_not_a_sitemap(self, data):
        with pytest.raises(ValueError):
            SitemapParser.parse(data)

    def test_external_entities_are_not_resolved(self, tmp_path):
        secret = tmp_path / "secret.txt"
        secret.write_text("TOP SECRET")
        data = (
            f'<?xml version="1.0"?><!DOCTYPE urlset [<!ENTITY x SYSTEM "{secret.as_uri()}">]>'
            f"<urlset {NS}><url><loc>https://s.com/&x;</loc></url></urlset>"
        ).encode()
        _, urls = SitemapParser.parse(data)
        assert not any("TOP SECRET" in url for url in urls)

    def test_gzip_bomb_is_rejected(self, monkeypatch):
        monkeypatch.setattr(SitemapParser, "MAX_SIZE", 1000)
        with pytest.raises(ValueError):
            SitemapParser.parse(
                gzip.compress(b"<urlset>" + b" " * 10_000 + b"</urlset>")
            )


# --- Loading sitemaps and indexes ----------------------------------------------


class TestFetchSitemap:
    def test_plain_sitemap(self):
        urls, parser, _ = fetch(
            {"https://s.com/sitemap.xml": urlset("https://s.com/a", "https://s.com/b")}
        )
        assert urls == ["https://s.com/a", "https://s.com/b"]
        assert parser.get_stats() == {"loaded": 1, "failed": 0}

    def test_index_is_loaded_recursively(self):
        files = {
            "https://s.com/sitemap.xml": index(
                "https://s.com/pages.xml", "https://s.com/blog.xml.gz"
            ),
            "https://s.com/pages.xml": urlset("https://s.com/a", "https://s.com/b"),
            "https://s.com/blog.xml.gz": gzip.compress(urlset("https://s.com/blog/1")),
        }
        urls, parser, requested = fetch(files)
        assert urls == ["https://s.com/a", "https://s.com/b", "https://s.com/blog/1"]
        assert requested == list(files)  # one by one, in the listed order
        assert parser.loaded == 3

    def test_duplicates_are_removed(self):
        files = {
            "https://s.com/sitemap.xml": index(
                "https://s.com/1.xml", "https://s.com/2.xml"
            ),
            "https://s.com/1.xml": urlset("https://s.com/a", "https://s.com/b"),
            "https://s.com/2.xml": urlset("https://s.com/b", "https://s.com/c"),
        }
        assert fetch(files)[0] == [
            "https://s.com/a",
            "https://s.com/b",
            "https://s.com/c",
        ]

    def test_index_listing_itself_does_not_loop(self):
        files = {
            "https://s.com/sitemap.xml": index(
                "https://s.com/sitemap.xml", "https://s.com/1.xml"
            ),
            "https://s.com/1.xml": urlset("https://s.com/a"),
        }
        urls, _, requested = fetch(files)
        assert urls == ["https://s.com/a"]
        assert requested.count("https://s.com/sitemap.xml") == 1

    def test_nesting_is_limited(self):
        files = {
            f"https://s.com/{i}.xml": index(f"https://s.com/{i + 1}.xml")
            for i in range(5)
        }
        files["https://s.com/5.xml"] = urlset("https://s.com/deep")
        urls, _, requested = fetch(files, "https://s.com/0.xml", max_depth=2)
        assert urls == []
        assert requested == [
            "https://s.com/0.xml",
            "https://s.com/1.xml",
            "https://s.com/2.xml",
        ]

    def test_url_limit(self):
        files = {
            "https://s.com/sitemap.xml": index(
                "https://s.com/1.xml", "https://s.com/2.xml"
            ),
            "https://s.com/1.xml": urlset(*[f"https://s.com/{i}" for i in range(3)]),
            "https://s.com/2.xml": urlset(*[f"https://s.com/x{i}" for i in range(3)]),
        }
        urls, _, requested = fetch(files, max_urls=4)
        assert len(urls) == 4
        files["https://s.com/1.xml"] = urlset(*[f"https://s.com/{i}" for i in range(5)])
        _, _, requested = fetch(files, max_urls=4)
        assert "https://s.com/2.xml" not in requested  # limit reached: not loaded

    def test_broken_child_is_skipped(self):
        files = {
            "https://s.com/sitemap.xml": index(
                "https://s.com/missing.xml",
                "https://s.com/html.xml",
                "https://s.com/ok.xml",
            ),
            "https://s.com/html.xml": b"<html>oops</html>",
            "https://s.com/ok.xml": urlset("https://s.com/a"),
        }
        urls, parser, _ = fetch(files)
        assert urls == ["https://s.com/a"]
        assert parser.get_stats() == {"loaded": 2, "failed": 2}

    def test_missing_sitemap_gives_no_urls(self, caplog):
        with caplog.at_level("WARNING", logger="utils"):
            urls, parser, _ = fetch({})
        assert urls == [] and parser.failed == 1
        assert "Sitemap https://s.com/sitemap.xml skipped: HTTP 404" in caplog.text

    def test_relative_and_non_http_urls(self):
        files = {
            "https://s.com/maps/sitemap.xml": urlset(
                "/a", "b", "ftp://s.com/file", "mailto:x@s.com", "https://other.com/c"
            )
        }
        urls, _, _ = fetch(files, "https://s.com/maps/sitemap.xml")
        assert urls == [
            "https://s.com/a",
            "https://s.com/maps/b",
            "https://other.com/c",
        ]

    def test_download_is_retried(self):
        answers = [
            aiohttp.ClientResponseError(None, (), status=503),
            urlset("https://s.com/a"),
        ]

        async def fetcher(url):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        parser = SitemapParser(
            fetcher=fetcher, retry_strategy=RetryStrategy(base_delay=0, max_delay=0)
        )
        assert asyncio.run(parser.fetch_sitemap("https://s.com/sitemap.xml")) == [
            "https://s.com/a"
        ]

    @pytest.mark.parametrize("kwargs", [{"max_urls": 0}, {"max_depth": -1}])
    def test_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            SitemapParser(**kwargs)


# --- HTTP ---------------------------------------------------------------------------


async def serve(routes: dict[str, web.Response], scenario):
    """Run scenario(base_url) against an aiohttp server on localhost."""
    app = web.Application()
    seen_agents = []
    for path, body in routes.items():

        async def handler(request, body=body):
            seen_agents.append(request.headers.get("User-Agent"))
            return web.Response(body=body)

        app.router.add_get(path, handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        return await scenario(f"http://127.0.0.1:{port}"), seen_agents
    finally:
        await runner.cleanup()


class TestHttp:
    def test_gzip_file_over_http(self):
        body = gzip.compress(urlset(*[f"https://s.com/{i}" for i in range(5000)]))

        async def scenario(base):
            parser = SitemapParser(user_agent="MyBot/1.0")
            return await parser.fetch_sitemap(base + "/sitemap.xml.gz")

        urls, agents = asyncio.run(serve({"/sitemap.xml.gz": body}, scenario))
        assert len(urls) == 5000  # read whole, not only the first chunk
        assert agents == ["MyBot/1.0"]

    def test_too_large_file(self, monkeypatch):
        monkeypatch.setattr(SitemapParser, "MAX_SIZE", 100 * 1024)

        async def scenario(base):
            parser = SitemapParser()
            urls = await parser.fetch_sitemap(base + "/sitemap.xml")
            return urls, parser.failed

        body = urlset(*[f"https://s.com/{i}" for i in range(10_000)])
        (urls, failed), _ = asyncio.run(serve({"/sitemap.xml": body}, scenario))
        assert urls == [] and failed == 1


# --- robots.txt Sitemap: lines ------------------------------------------------------


def robots_with(text: str, status: int = 200) -> RobotsParser:
    async def fetcher(url):
        return status, text

    robots = RobotsParser(fetcher=fetcher)
    asyncio.run(robots.fetch_robots("https://s.com/"))
    return robots


class TestRobotsSitemaps:
    def test_sitemap_lines(self):
        robots = robots_with(
            "User-agent: *\nDisallow: /private\n"
            "Sitemap: https://s.com/a.xml\n"
            "SITEMAP:/b.xml  # relative, uppercase\n"
            "Sitemap: https://s.com/a.xml\n"
            "Sitemap:\n"
        )
        assert robots.get_sitemaps("https://s.com/page") == [
            "https://s.com/a.xml",
            "https://s.com/b.xml",
        ]
        assert not robots.can_fetch("https://s.com/private")  # rules still work

    def test_no_robots_txt(self):
        assert robots_with("", status=404).get_sitemaps("https://s.com/") == []


# --- AsyncCrawler(use_sitemap=True) -------------------------------------------------


def run_sitemap_crawl(
    sitemap_files, robots_txt=None, pages=None, **crawl_kwargs
) -> tuple[AsyncCrawler, dict]:
    crawler = AsyncCrawler(
        max_concurrent=3, max_depth=0, respect_robots=robots_txt is not None
    )
    if robots_txt is not None:

        async def robots_fetcher(url):
            return 200, robots_txt

        crawler.robots = RobotsParser(crawler.user_agent, fetcher=robots_fetcher)
    crawler.sitemaps._fetcher, crawler.requested_sitemaps = fake_site(sitemap_files)

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        if pages is not None and url not in pages:
            raise aiohttp.ClientResponseError(None, (), status=404)
        return "<html></html>", 200, "text/html"

    crawler.fetch_url = fake_fetch_url

    async def scenario():
        try:
            return await crawler.crawl(progress_interval=None, **crawl_kwargs)
        finally:
            await crawler.close()

    return crawler, asyncio.run(scenario())


class TestCrawlerSitemap:
    def test_sitemap_pages_are_crawled(self):
        crawler, results = run_sitemap_crawl(
            {"https://s.com/sitemap.xml": urlset("https://s.com/a", "https://s.com/b")},
            start_urls=["https://s.com/"],
            use_sitemap=True,
        )
        # max_depth=0: without the sitemap only the start page would be crawled
        assert set(results) == {"https://s.com/", "https://s.com/a", "https://s.com/b"}

    def test_sitemap_downloads_are_not_counted_as_pages(self):
        crawler, results = run_sitemap_crawl(
            {"https://s.com/sitemap.xml": urlset("https://s.com/a")},
            start_urls=["https://s.com/"],
            use_sitemap=True,
        )
        # 2 pages; the sitemap file is retried the same way but counted apart
        assert crawler.get_error_stats()["calls"] == 2
        assert crawler.sitemaps.retry_strategy.stats.calls == 1
        assert (
            crawler.sitemaps.retry_strategy.policies is crawler.retry_strategy.policies
        )

    def test_sitemaps_from_robots_txt(self):
        crawler, results = run_sitemap_crawl(
            {
                "https://s.com/maps/main.xml": urlset(
                    "https://s.com/a", "https://s.com/secret"
                )
            },
            robots_txt="User-agent: *\nDisallow: /secret\nSitemap: https://s.com/maps/main.xml\n",
            start_urls=["https://s.com/"],
            use_sitemap=True,
        )
        assert crawler.requested_sitemaps == ["https://s.com/maps/main.xml"]
        assert set(results) == {"https://s.com/", "https://s.com/a"}
        assert list(crawler.blocked_urls) == [
            "https://s.com/secret"
        ]  # robots.txt applies

    def test_filters_apply_to_sitemap_urls(self):
        _, results = run_sitemap_crawl(
            {
                "https://s.com/sitemap.xml": urlset(
                    "https://s.com/a", "https://s.com/file.pdf", "https://other.com/x"
                )
            },
            start_urls=["https://s.com/"],
            use_sitemap=True,
            same_domain_only=True,
        )
        assert set(results) == {"https://s.com/", "https://s.com/a"}

    def test_max_pages_limits_sitemap_urls(self):
        _, results = run_sitemap_crawl(
            {
                "https://s.com/sitemap.xml": urlset(
                    *[f"https://s.com/{i}" for i in range(50)]
                )
            },
            start_urls=["https://s.com/"],
            use_sitemap=True,
            max_pages=5,
        )
        assert len(results) == 5

    def test_one_sitemap_per_site(self):
        crawler, _ = run_sitemap_crawl(
            {
                "https://a.com/sitemap.xml": urlset("https://a.com/1"),
                "https://b.com/sitemap.xml": urlset("https://b.com/1"),
            },
            start_urls=["https://a.com/", "https://a.com/x", "https://b.com/"],
            use_sitemap=True,
        )
        assert crawler.requested_sitemaps == [
            "https://a.com/sitemap.xml",
            "https://b.com/sitemap.xml",
        ]

    def test_missing_sitemap_does_not_stop_the_crawl(self):
        _, results = run_sitemap_crawl(
            {}, start_urls=["https://s.com/"], use_sitemap=True
        )
        assert list(results) == ["https://s.com/"]

    def test_sitemap_is_not_used_by_default(self):
        crawler, _ = run_sitemap_crawl(
            {"https://s.com/sitemap.xml": urlset("https://s.com/a")},
            start_urls=["https://s.com/"],
        )
        assert crawler.requested_sitemaps == []


class TestRobotsReadWhole:
    def test_large_robots_txt_is_read_whole(self):
        text = "User-agent: *\n" + "".join(f"Disallow: /p{i}\n" for i in range(20_000))
        text += "Disallow: /last\n"  # ~350 KB, below MAX_SIZE

        async def scenario(base):
            robots = RobotsParser()
            await robots.fetch_robots(base + "/")
            return robots.can_fetch(base + "/last")

        allowed, _ = asyncio.run(serve({"/robots.txt": text.encode()}, scenario))
        assert not allowed
