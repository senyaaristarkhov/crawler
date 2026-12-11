"""Day 7, item 12: proxies, headers, cookies and sessions."""

import asyncio
import base64
import json

import aiohttp
import pytest
import yaml
from aiohttp import web

import main as cli
from config import ConfigError, CrawlerConfig, load_config
from main import AdvancedCrawler, AsyncCrawler
from utils import RetryStrategy

PAGES = {
    "/": "<title>Home</title><a href='/1'>1</a><a href='/2'>2</a>",
    "/1": "<title>One</title>",
    "/2": "<title>Two</title>",
}


def make_site(log: list):
    """The site: sets a cookie on "/", records every request."""

    async def handler(request):
        log.append(
            {
                "path": request.path,
                "cookies": dict(request.cookies),
                "headers": dict(request.headers),
            }
        )
        if request.path == "/robots.txt":
            return web.Response(text="User-agent: *\nAllow: /\n")
        if request.path not in PAGES:
            return web.Response(status=404)
        response = web.Response(text=PAGES[request.path], content_type="text/html")
        if request.path == "/":
            response.set_cookie("visit", "1")
        return response

    app = web.Application()
    app.router.add_get("/{path:.*}", handler)
    return app


def make_proxy(log: list):
    """A forward HTTP proxy: gets "GET http://site/path" and fetches it."""

    async def handler(request):
        log.append(
            {
                "url": str(request.url),
                "auth": request.headers.get("Proxy-Authorization"),
            }
        )
        headers = {
            k: v
            for k, v in request.headers.items()
            if k.lower() not in ("host", "proxy-authorization", "proxy-connection")
        }
        async with aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar()) as s:
            async with s.get(str(request.url), headers=headers) as resp:
                body = await resp.read()
                out = web.Response(body=body, status=resp.status)
                for name in ("Content-Type", "Set-Cookie"):
                    for value in resp.headers.getall(name, []):
                        out.headers.add(name, value)
                return out

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", handler)
    return app


async def serve(app) -> tuple[web.AppRunner, str]:
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    return runner, f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"


def run(scenario, proxies: int = 0):
    """scenario(site_url, site_log, [(proxy_url, proxy_log), ...])"""

    async def main():
        site_log, runners, proxy_info = [], [], []
        runner, site = await serve(make_site(site_log))
        runners.append(runner)
        for _ in range(proxies):
            proxy_log = []
            runner, url = await serve(make_proxy(proxy_log))
            runners.append(runner)
            proxy_info.append((url, proxy_log))
        try:
            return await scenario(site + "/", site_log, proxy_info)
        finally:
            for runner in runners:
                await runner.cleanup()

    return asyncio.run(main())


async def crawl(start, **options):
    options.setdefault("max_concurrent", 1)  # one by one: a predictable order
    crawler = AsyncCrawler(**options)
    try:
        await crawler.crawl([start], progress_interval=None)
    finally:
        await crawler.close()
    return crawler


# --- proxies ------------------------------------------------------------------


def test_everything_goes_through_one_proxy():
    async def scenario(site, site_log, proxies):
        ((proxy, proxy_log),) = proxies
        crawler = await crawl(site, proxies=[proxy], respect_robots=True)
        return crawler, proxy_log

    crawler, proxy_log = run(scenario, proxies=1)
    assert len(crawler.processed_urls) == 3
    paths = sorted(entry["url"].rsplit("/", 1)[1] for entry in proxy_log)
    assert paths == ["", "1", "2", "robots.txt"]  # robots.txt too


def test_several_proxies_take_turns():
    async def scenario(site, site_log, proxies):
        await crawl(site, proxies=[url for url, _ in proxies])
        return [len(log) for _, log in proxies]

    counts = run(scenario, proxies=2)
    assert sorted(counts) == [1, 2]  # 3 pages: 2 through one, 1 through the other


def test_proxy_password_is_sent_and_not_reported():
    async def scenario(site, site_log, proxies):
        ((proxy, proxy_log),) = proxies
        with_auth = proxy.replace("http://", "http://bob:s3cret@")
        crawler = await crawl(site, proxies=[with_auth])
        return crawler, proxy_log

    crawler, proxy_log = run(scenario, proxies=1)
    expected = "Basic " + base64.b64encode(b"bob:s3cret").decode()
    assert {entry["auth"] for entry in proxy_log} == {expected}
    assert "s3cret" not in json.dumps(crawler.get_report(), default=str)


def test_dead_proxy_fails_pages_instead_of_hanging():
    async def scenario(site, site_log, proxies):
        crawler = await crawl(
            site,
            proxies=["http://127.0.0.1:9"],  # nobody listens there
            retry_strategy=RetryStrategy(max_retries=0),
            connect_timeout=0.5,  # Windows answers "refused" only after ~2 s
        )
        return crawler, site_log

    crawler, site_log = run(scenario)
    (details,) = crawler.error_details.values()
    # Refused at once (NetworkError) or no answer in time (timeout).
    assert details["type"] in ("NetworkError", "RequestTimeoutError")
    assert crawler.stats.elapsed < 5
    assert site_log == []


@pytest.mark.parametrize("proxy", ["socks5://127.0.0.1:1080", "127.0.0.1:3128"])
def test_unsupported_proxy(proxy):
    with pytest.raises(ValueError, match="http:// or https://"):
        AsyncCrawler(proxies=[proxy])
    with pytest.raises(ConfigError, match="http:// or https://"):
        AdvancedCrawler.from_config({"session": {"proxies": [proxy]}}, False)


# --- headers and cookies -------------------------------------------------------


def test_extra_headers():
    async def scenario(site, site_log, proxies):
        await crawl(site, headers={"Accept-Language": "ru", "X-Test": "1"})
        return site_log

    for request in run(scenario):
        assert request["headers"]["Accept-Language"] == "ru"
        assert request["headers"]["X-Test"] == "1"
        assert request["headers"]["User-Agent"] == AsyncCrawler.DEFAULT_USER_AGENT


def test_cookies_are_kept_like_in_a_browser():
    async def scenario(site, site_log, proxies):
        await crawl(site)
        return site_log

    first, *others = run(scenario)
    assert first["path"] == "/" and first["cookies"] == {}
    assert others and all(r["cookies"] == {"visit": "1"} for r in others)


def test_no_cookies():
    async def scenario(site, site_log, proxies):
        await crawl(site, use_cookies=False)
        return site_log

    assert all(request["cookies"] == {} for request in run(scenario))


def test_cookies_from_the_settings_go_to_their_site_only():
    async def scenario(site, site_log, proxies):
        host = site.split("//")[1].rstrip("/")  # 127.0.0.1:port
        await crawl(
            site,
            cookies={host: {"session": "abc"}, "other.com": {"secret": "no"}},
        )
        return site_log

    first = run(scenario)[0]
    assert first["cookies"] == {"session": "abc"}


def test_cookies_file_continues_the_session(tmp_path):
    path = tmp_path / "state" / "cookies.json"

    async def scenario(site, site_log, proxies):
        await crawl(site, cookies_file=path)  # the site sets visit=1
        site_log.clear()
        await crawl(site, cookies_file=path)  # a new crawler, the same session
        return site_log

    first_request = run(scenario)[0]
    assert first_request["cookies"] == {"visit": "1"}  # sent from the start
    assert "visit" in path.read_text(encoding="utf-8")


def test_broken_cookies_file_is_not_fatal(tmp_path, caplog):
    path = tmp_path / "cookies.json"
    path.write_text("not json", encoding="utf-8")

    async def scenario(site, site_log, proxies):
        return await crawl(site, cookies_file=path)

    crawler = run(scenario)
    assert len(crawler.processed_urls) == 3
    assert "Cannot load cookies" in caplog.text


# --- settings file and command line --------------------------------------------


def test_session_settings(tmp_path):
    path = tmp_path / "c.yaml"
    path.write_text(
        """
session:
  proxies: [http://p1:3128, http://p2:3128]
  headers: {Accept-Language: ru}
  cookies:
    quotes.toscrape.com: {session: abc}
  cookies_file: cookies.json
  use_cookies: true
""",
        encoding="utf-8",
    )
    crawler = AdvancedCrawler(load_config(path))
    assert crawler.proxies == ["http://p1:3128", "http://p2:3128"]
    assert crawler.headers == {"Accept-Language": "ru"}
    assert crawler.cookies == {"quotes.toscrape.com": {"session": "abc"}}
    assert str(crawler.cookies_file) == "cookies.json"


@pytest.mark.parametrize(
    "session, message",
    [
        ({"headers": {"X-Id": 5}}, "session.headers.X-Id: must be a string"),
        ({"headers": ["X-Id: 5"]}, "session.headers: must be a section of name: value"),
        ({"cookies": {"a.com": "x=1"}}, "session.cookies.a.com: must be a section"),
    ],
)
def test_session_settings_errors(session, message):
    with pytest.raises(ConfigError, match=message):
        CrawlerConfig.from_dict({"session": session})


def test_command_line(capsys):
    code = cli.main(
        [
            "--urls", "https://a.com",
            "--proxy", "http://p1:3128", "--proxy", "http://p2:3128",
            "--header", "Accept-Language: ru",
            "--header", "X-Token:abc",
            "--cookies-file", "c.json",
            "--no-cookies",
            "--show-config",
        ]
    )  # fmt: skip
    assert code == 0
    session = yaml.safe_load(capsys.readouterr().out)["session"]
    assert session == {
        "proxies": ["http://p1:3128", "http://p2:3128"],
        "headers": {"Accept-Language": "ru", "X-Token": "abc"},
        "cookies": {},
        "cookies_file": "c.json",
        "use_cookies": False,
    }


def test_command_line_bad_header(capsys):
    with pytest.raises(SystemExit):
        cli.main(["--urls", "https://a.com", "--header", "no colon"])
    assert 'must be "Name: value"' in capsys.readouterr().err
