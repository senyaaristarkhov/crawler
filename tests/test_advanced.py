"""Day 7, item 8: AdvancedCrawler, the crawler set up by a settings file."""

import asyncio
import json
import logging

import pytest
from aiohttp import web

from config import ConfigError, CrawlerConfig
from main import AdvancedCrawler, AsyncCrawler

PAGES = {
    "/": "<title>Home</title><a href='/1'>1</a><a href='/2'>2</a><a href='/private'>p</a>",
    "/1": "<title>One</title><a href='/3'>3</a>",
    "/3": "<title>Three</title>",
    "/private": "<title>Secret</title>",
}


async def handler(request):
    if request.path == "/robots.txt":
        return web.Response(text="User-agent: *\nDisallow: /private\n")
    if request.path in PAGES:
        return web.Response(text=PAGES[request.path], content_type="text/html")
    return web.Response(status=404)


def run_on_site(scenario):
    """Start the site on localhost, call scenario(url), stop the site."""

    async def main():
        app = web.Application()
        app.router.add_get("/{path:.*}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        try:
            return await scenario(f"http://127.0.0.1:{port}/")
        finally:
            await runner.cleanup()

    return asyncio.run(main())


def settings(url: str, tmp_path, **sections) -> dict:
    data = {
        "start_urls": [url],
        "crawl": {"max_depth": 1, "progress_interval": None},
        "politeness": {"respect_robots": True},
        "output": {
            "files": [str(tmp_path / "pages.jsonl"), str(tmp_path / "pages.db")],
            "report_html": str(tmp_path / "report.html"),
            "report_json": str(tmp_path / "stats.json"),
        },
    }
    for name, values in sections.items():
        data[name] = data.get(name, {}) | values
    return data


@pytest.fixture
def clean_logging():
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield root
    for handler in root.handlers:
        if handler not in handlers:
            handler.close()
    root.handlers[:] = handlers
    root.setLevel(level)


def test_is_an_async_crawler():
    assert issubclass(AdvancedCrawler, AsyncCrawler)


def test_full_cycle_from_a_file(tmp_path, clean_logging):
    """The demo of the task: from_config, crawl, get_stats, report, close."""

    async def scenario(url):
        data = settings(url, tmp_path, logging={"file": str(tmp_path / "c.log")})
        path = tmp_path / "config.yaml"
        path.write_text(json.dumps(data), encoding="utf-8")  # JSON is valid YAML
        crawler = AdvancedCrawler.from_config(path)
        results = await crawler.crawl()
        stats = crawler.get_stats()
        crawler.export_to_html_report(tmp_path / "mine.html")
        await crawler.close()
        return results, stats

    results, stats = run_on_site(scenario)
    assert {page["title"] for page in results.values()} == {"Home", "One"}
    assert stats["total_pages"] == 3  # /, /1 and /2 (404); depth 1: no /3
    assert stats["successful"] == 2
    assert stats["failed"] == 1
    assert stats["blocked"] == 1
    assert stats["storage"]["JSONStorage pages.jsonl"]["saved"] == 2
    assert len((tmp_path / "pages.jsonl").read_text("utf-8").splitlines()) == 2
    # Reports from the settings are written by crawl() itself.
    assert (
        json.loads((tmp_path / "stats.json").read_text("utf-8"))["stats"]["failed"] == 1
    )
    assert "Crawl report" in (tmp_path / "report.html").read_text("utf-8")
    assert (tmp_path / "mine.html").exists()
    assert "Crawl finished" in (tmp_path / "c.log").read_text("utf-8")


def test_arguments_override_the_settings(tmp_path):
    async def scenario(url):
        async with AdvancedCrawler.from_config(
            settings(url, tmp_path), configure_logging=False
        ) as crawler:
            await crawler.crawl([url + "1"], max_pages=1)
            return crawler

    crawler = run_on_site(scenario)
    assert list(crawler.processed_urls) == [crawler.start_urls[0]]
    assert crawler.start_urls[0].endswith("/1")
    assert crawler.get_stats()["total_pages"] == 1
    assert crawler._session is None or crawler._session.closed  # async with: closed


def test_without_files_and_reports(tmp_path):
    async def scenario(url):
        config = CrawlerConfig(start_urls=[url])
        config.set("crawl.max_pages", 2)
        config.set("crawl.progress_interval", None)
        async with AdvancedCrawler.from_config(config, configure_logging=False) as c:
            await c.crawl()
            return c

    crawler = run_on_site(scenario)
    stats = crawler.get_stats()
    assert stats["total_pages"] == 2
    assert stats["storage"] is None
    assert crawler.save_reports() == []
    assert list(tmp_path.iterdir()) == []


def test_logging_is_left_alone_when_asked(tmp_path, clean_logging):
    before = clean_logging.handlers[:]
    AdvancedCrawler.from_config({"logging": {"file": str(tmp_path / "x.log")}}, False)
    assert clean_logging.handlers == before
    assert not (tmp_path / "x.log").exists()


@pytest.mark.parametrize(
    "data, message",
    [
        ({"crawl": {"max_pgaes": 5}}, "max_pages"),
        ({"retry": {"max_retries": -1}}, "max_retries"),
        ({"output": {"files": ["pages.xlsx"]}}, "xlsx"),
    ],
)
def test_bad_settings(data, message):
    with pytest.raises(ConfigError, match=message):
        AdvancedCrawler.from_config(data, configure_logging=False)


def test_no_start_urls():
    crawler = AdvancedCrawler()
    with pytest.raises(ConfigError, match="start_urls"):
        asyncio.run(crawler.crawl())


def test_report_error_does_not_hide_the_result(tmp_path, monkeypatch, caplog):
    def broken(self, filename):
        raise OSError("disk full")

    monkeypatch.setattr(AdvancedCrawler, "export_to_html_report", broken)

    async def scenario(url):
        async with AdvancedCrawler.from_config(
            settings(url, tmp_path), configure_logging=False
        ) as crawler:
            return await crawler.crawl()

    with caplog.at_level(logging.ERROR, logger="main"):
        results = run_on_site(scenario)
    assert len(results) == 2
    assert "Could not write the reports" in caplog.text
