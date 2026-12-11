import argparse
import asyncio
import contextlib
import copy
from concurrent.futures import ProcessPoolExecutor
import dataclasses
import itertools
import logging
import re
import sys
import time
from datetime import datetime, timezone
from collections import Counter
from pathlib import Path

from urllib.parse import urldefrag, urljoin, urlparse

import aiohttp
import aiohttp.abc
import yaml
from bs4 import BeautifulSoup
from yarl import URL

from config import (
    LEVELS,
    STORAGE_FORMATS,
    ConfigError,
    CrawlerConfig,
    load_config,
    setup_logging,
    write_template,
)
from models import (
    CrawlerError,
    DataStorage,
    MultiStorage,
    StorageError,
    classify_error,
    describe_error,
    storage_stats,
)
from stats import CrawlerStats, ProgressBar, export_to_html, export_to_json
from utils import (
    DEFAULT_USER_AGENT,
    CircuitBreaker,
    CrawlerQueue,
    RateLimiter,
    RequestMonitor,
    RetryStrategy,
    RobotsParser,
    SemaphoreManager,
    SitemapParser,
)

logger = logging.getLogger(__name__)


class AsyncCrawler:
    # URLs that are almost certainly files, not HTML pages: they end with
    # one of these extensions, optionally followed by a ?query.
    DEFAULT_EXCLUDE_PATTERNS = (
        r"\.(?:"
        r"pdf|docx?|xlsx?|pptx?|odt|rtf|csv"  # documents
        r"|zip|rar|7z|tar|gz|bz2|xz"  # archives
        r"|jpe?g|png|gif|svg|webp|bmp|ico|tiff?"  # images
        r"|mp3|wav|ogg|flac|mp4|avi|mov|wmv|webm|mkv"  # audio, video
        r"|css|js|json|xml|rss|woff2?|ttf|eot"  # site assets, feeds
        r"|exe|msi|dmg|apk|iso|bin"  # executables
        r")(?:\?|$)",
    )

    DEFAULT_USER_AGENT = DEFAULT_USER_AGENT
    # Used for rotation when user_agents is not given: names of our own bot,
    # not fake browsers, so sites can still tell who is crawling them.
    DEFAULT_USER_AGENTS = (
        "AsyncCrawler/1.0",
        "AsyncCrawler-Desktop/1.0",
        "AsyncCrawler-Mobile/1.0",
    )

    def __init__(
        self,
        max_concurrent: int = 10,
        max_depth: int = 3,
        max_per_domain: int = 2,
        requests_per_second: float | None = None,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        respect_robots: bool = False,
        user_agent: str = DEFAULT_USER_AGENT,
        rotate_user_agents: bool = False,
        user_agents: list[str] | None = None,
        retry_strategy: RetryStrategy | None = None,
        total_timeout: float | None = 30.0,
        connect_timeout: float | None = 5.0,
        read_timeout: float | None = 10.0,
        timeout_growth: float = 1.5,
        circuit_breaker: CircuitBreaker | None = None,
        storage: DataStorage | MultiStorage | None = None,
        parse_workers: int = 0,
        keep_pages: bool = True,
        proxies: list[str] | None = None,
        headers: dict[str, str] | None = None,
        cookies: dict[str, dict[str, str]] | None = None,
        cookies_file: str | Path | None = None,
        use_cookies: bool = True,
    ):
        """
        requests_per_second, min_delay, jitter: delays between requests to
        one domain (see RateLimiter); by default there are none.
        respect_robots: check robots.txt before each page and honour its
        Crawl-delay.
        user_agent: User-Agent header of all requests.
        rotate_user_agents: take the User-Agent of each page in turns from
        user_agents (DEFAULT_USER_AGENTS if not given) instead.
        retry_strategy: when and how to retry a failed download
        (RetryStrategy() if not given: temporary and network errors are
        retried with exponential backoff, 404/403 are not).
        total_timeout, connect_timeout, read_timeout: seconds for the whole
        request, for getting a connection and between two pieces of the
        answer; None means no limit. Every retry multiplies them by
        timeout_growth (30 s, 45 s, 67.5 s, ... by default), so a slow
        server gets more time instead of failing the same way again.
        circuit_breaker: block a domain for a while when too many of its
        requests fail (see CircuitBreaker); off by default.
        parse_workers: parse HTML in that many processes. 0 (default):
        in the crawler's own thread. Parsing takes ~3 ms of CPU per page,
        so one process parses at most ~300 pages/s; worker processes use
        more cores, but need ~1 s to start: worth it for big, fast crawls.
        On Windows and macOS the processes import the starting script again:
        it must run the crawl under `if __name__ == "__main__":`.
        keep_pages: keep every parsed page in processed_urls. False: keep
        only url, title, status_code, depth and crawled_at there (the full
        page still goes to storage), so memory does not grow with the text
        of every page in big crawls.
        proxies: HTTP(S) proxies, e.g. ["http://user:password@host:3128"].
        With one, every request goes through it (robots.txt and sitemaps
        too); with several, page requests take them in turns, so a retry
        goes through the next one.
        headers: extra headers of every request, e.g. {"Accept-Language":
        "ru"}; User-Agent is set by user_agent.
        cookies: cookies sent to their site from the start, e.g.
        {"quotes.toscrape.com": {"session": "abc"}} (a session copied from
        the browser after logging in).
        cookies_file: a JSON file with the cookies of the session: loaded
        before the first request if it exists, written by close(). The next
        run continues the same session.
        use_cookies: keep cookies the sites set and send them back (a
        session, like a browser). False: no cookies at all.
        """
        if max_depth < 0:
            raise ValueError("max_depth must be 0 or more")
        if parse_workers < 0:
            raise ValueError("parse_workers must be 0 or more")
        for proxy in proxies or []:
            if urlparse(proxy).scheme not in ("http", "https"):
                raise ValueError(f"proxy must be http:// or https://: {proxy!r}")
        for name, value in [
            ("total_timeout", total_timeout),
            ("connect_timeout", connect_timeout),
            ("read_timeout", read_timeout),
        ]:
            if value is not None and value <= 0:
                raise ValueError(f"{name} must be positive or None")
        if timeout_growth < 1:
            raise ValueError("timeout_growth must be at least 1")
        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self._session = None
        self.parser = HTMLParser()
        self.parse_workers = parse_workers
        self._parse_pool: ProcessPoolExecutor | None = None
        self.keep_pages = keep_pages
        self.proxies = list(proxies or [])
        self._proxy_cycle = itertools.cycle(self.proxies)
        self.headers = dict(headers or {})
        self.cookies = {site: dict(values) for site, values in (cookies or {}).items()}
        self.cookies_file = Path(cookies_file) if cookies_file else None
        self.use_cookies = use_cookies
        self.storage = storage
        self.semaphores = SemaphoreManager(max_concurrent, max_per_domain)
        self.rate_limiter = RateLimiter(
            requests_per_second,
            per_domain=True,
            jitter=jitter,
            min_delay=min_delay,
        )

        self.user_agent = user_agent
        self.rotate_user_agents = rotate_user_agents
        self.user_agents = list(user_agents or self.DEFAULT_USER_AGENTS)
        self._user_agent_cycle = itertools.cycle(self.user_agents)
        self.robots = RobotsParser(user_agent) if respect_robots else None
        self.retry_strategy = retry_strategy or RetryStrategy()
        # Sitemaps are retried the same way, but counted apart: their
        # downloads are not pages (get_error_stats()["calls"]).
        sitemap_retries = copy.copy(self.retry_strategy)
        sitemap_retries.reset_stats()
        self.sitemaps = SitemapParser(user_agent, retry_strategy=sitemap_retries)
        self.total_timeout = total_timeout
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.timeout_growth = timeout_growth
        self.circuit_breaker = circuit_breaker
        self.stats = CrawlerStats()  # pages, requests, status codes, domains
        self.monitor = RequestMonitor()
        self._attempts: Counter[str] = Counter()  # download attempts per URL

        # Crawl state, reset by every crawl() call
        self.visited_urls: set[str] = set()
        self.start_urls: list[str] = []
        self.processed_urls: dict[str, dict] = {}
        self.failed_urls: dict[str, str] = {}
        # url -> type, message, status, attempts, ... of the final error
        self.error_details: dict[str, dict] = {}
        self.blocked_urls: dict[str, str] = {}  # url -> blocked User-Agent

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                limit_per_host=0,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=self._make_timeout(attempt=1),
                headers={**self.headers, "User-Agent": self.user_agent},
                cookie_jar=self._make_cookie_jar(),
                # The first proxy is the session's: robots.txt and sitemaps
                # use it too. Pages rotate the others (fetch_url).
                proxy=self.proxies[0] if self.proxies else None,
            )
        return self._session

    def _make_cookie_jar(self) -> aiohttp.abc.AbstractCookieJar:
        if not self.use_cookies:
            return aiohttp.DummyCookieJar()
        # unsafe=True: also keep cookies of sites addressed by IP.
        jar = aiohttp.CookieJar(unsafe=True)
        if self.cookies_file is not None and self.cookies_file.exists():
            try:
                jar.load(self.cookies_file)
                logger.info("Cookies loaded from %s", self.cookies_file)
            except Exception as e:  # a broken file must not stop the crawl
                logger.warning("Cannot load cookies from %s: %r", self.cookies_file, e)
        for site, values in self.cookies.items():
            jar.update_cookies(
                values, URL(site if "://" in site else f"http://{site}/")
            )
        return jar

    def _save_cookies(self) -> None:
        if self.cookies_file is None or not self.use_cookies or self._session is None:
            return
        try:
            self.cookies_file.parent.mkdir(parents=True, exist_ok=True)
            self._session.cookie_jar.save(self.cookies_file)
        except OSError as e:
            logger.warning("Cannot save cookies to %s: %r", self.cookies_file, e)

    def _make_timeout(self, attempt: int) -> aiohttp.ClientTimeout:
        """Timeouts for attempt number `attempt` (1, 2, ...): they grow."""
        factor = self.timeout_growth ** (attempt - 1)

        def scaled(seconds: float | None) -> float | None:
            return None if seconds is None else seconds * factor

        return aiohttp.ClientTimeout(
            total=scaled(self.total_timeout),
            connect=scaled(self.connect_timeout),  # incl. waiting for the pool
            sock_connect=None,
            sock_read=scaled(self.read_timeout),
            ceil_threshold=5,
        )

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        same_domain_only: bool = False,
        exclude_patterns: list[str | re.Pattern] | None = None,
        include_patterns: list[str | re.Pattern] | None = None,
        progress_interval: float | None = 1.0,
        use_sitemap: bool = False,
    ) -> dict[str, dict]:
        """Crawl from start_urls following links, breadth-first.

        exclude_patterns / include_patterns are regular expressions searched
        anywhere in a found link (case-insensitive). A link matching any
        exclude pattern is skipped. If include_patterns is given, a link must
        match at least one of them. Exclude wins over include. Start URLs are
        not checked against the patterns.

        If exclude_patterns is None, DEFAULT_EXCLUDE_PATTERNS is used to skip
        links to files (pdf, images, archives, ...). Pass [] to disable it.

        Progress (stats.ProgressBar: bar, percent, speed, ETA, active
        tasks) is shown on stderr every progress_interval seconds; in a
        terminal the line is redrawn in place, at most every 0.25 s. None
        disables it.

        use_sitemap: before crawling, add the pages from the sitemaps of the
        start URLs' sites (see _enqueue_from_sitemaps) as start pages. They
        pass the filters and robots.txt like found links.

        Returns processed_urls: {url: parsed page}. Pages that failed are
        in failed_urls, pages forbidden by robots.txt are in blocked_urls
        (they do not count towards max_pages), every page that was fetched
        is in visited_urls.
        """
        if max_pages < 1:
            raise ValueError("max_pages must be at least 1")
        if progress_interval is not None and progress_interval <= 0:
            raise ValueError("progress_interval must be more than 0 or None")
        if exclude_patterns is None:
            exclude_patterns = self.DEFAULT_EXCLUDE_PATTERNS
        self._exclude = self._compile_patterns(exclude_patterns, "exclude")
        self._include = self._compile_patterns(include_patterns, "include")

        self._crawl_max_depth = self.max_depth
        self._crawl_max_pages = max_pages
        self.start_urls = list(start_urls)  # for reports
        self._pages_started = 0
        self._crawl_queue = CrawlerQueue()
        self._depths: dict[str, int] = {}
        self._queued_per_domain: Counter[str] = Counter()
        self.visited_urls = set()
        self.processed_urls = {}
        self.failed_urls = {}
        self.blocked_urls = {}
        self.error_details = {}
        self.monitor = RequestMonitor()
        self.stats = CrawlerStats()
        self._attempts = Counter()
        self.retry_strategy.reset_stats()
        self.sitemaps.reset_stats()
        # robots.txt and sitemaps are downloaded through our session
        # (connections, User-Agent); it is created here, inside the loop.
        self.sitemaps.session = self._get_session()
        if self.robots is not None:
            self.robots.session = self._get_session()

        start_urls = [self._canonical_url(url) for url in start_urls]
        self._allowed_domains = (
            {urlparse(url).netloc for url in start_urls} if same_domain_only else None
        )
        for url in start_urls:
            if not self._enqueue(url, depth=0, check_patterns=False):
                logger.warning("Start URL skipped: %s", url)
        if use_sitemap:
            await self._enqueue_from_sitemaps(start_urls)

        logger.info(
            "Crawl started: %d start URL(s), max %d pages, depth %d",
            len(start_urls),
            max_pages,
            self.max_depth,
        )
        bar = ProgressBar() if progress_interval is not None else None
        try:
            async with asyncio.TaskGroup() as tg:
                for _ in range(self.max_concurrent):
                    tg.create_task(self._crawl_worker())
                progress = None
                if bar is not None:
                    progress = tg.create_task(
                        self._report_progress(bar, progress_interval)
                    )
                await self._crawl_queue.join()
                self._crawl_queue.shutdown()
                if progress is not None:
                    progress.cancel()  # its loop never ends by itself
        finally:
            self.stats.finish()
            if bar is not None:
                bar.finish(self.get_crawl_stats())  # also on Ctrl+C or errors
        logger.info(
            "Crawl finished in %.1f s: %d ok, %d failed, %d blocked",
            self.stats.elapsed,
            self.stats.successful,
            self.stats.failed,
            self.stats.blocked,
        )
        if self.storage is not None:
            # Write the last, incomplete batch: the data is on disk when
            # crawl() returns, even if close() is never called.
            await self._store(self.storage.flush())
        return self.processed_urls

    def get_crawl_stats(self) -> dict:
        """Current crawl state, also used for the progress line.

        Page counts, time and speed come from self.stats (CrawlerStats), the
        one place they are counted; the rest is the live state of the queue,
        the semaphores and the rate monitor. See self.stats.get_stats() for
        the full report: status codes, domains, ...
        """
        queue_stats = self._crawl_queue.get_stats()
        return {
            "processed": self.stats.successful,
            "failed": self.stats.failed,
            "blocked": self.stats.blocked,
            "queued": queue_stats["queued"],
            "in_progress": queue_stats["in_progress"],
            "active_requests": self.semaphores.get_stats()["active"],
            "max_pages": self._crawl_max_pages,
            "elapsed": self.stats.elapsed,  # stops growing when the crawl ends
            "pages_per_sec": self.stats.pages_per_sec,
            "retries": self.retry_strategy.stats.retries,
            # requests, current_rps, avg_rps, avg_interval, min_interval,
            # avg_wait (see RequestMonitor)
            **self.monitor.get_stats(),
            # {file: saved, failed, batches, write_errors, buffered}
            "storage": storage_stats(self.storage),
        }

    def get_error_stats(self) -> dict:
        """Error statistics of the current crawl.

        errors_by_type: every failed download attempt, by error type;
        succeeded_after_retry: pages that loaded only after a retry;
        avg_retry_time: seconds per retry (pause + the retried attempt);
        permanent_errors: {url: error} that will not work on a retry;
        failed_by_type: pages that finally failed, by error type;
        plus calls, succeeded, failed, retries, retries_exhausted.
        """
        return {
            **self.retry_strategy.stats.as_dict(),
            "failed_by_type": dict(
                Counter(details["type"] for details in self.error_details.values())
            ),
            "circuits_opened": self._circuits_opened(),
        }

    def get_report(self, top_domains: int = 10, timeline_buckets: int = 30) -> dict:
        """Everything about the last crawl, for export_to_json / _html_report."""
        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "settings": {
                "start_urls": self.start_urls,
                "max_pages": getattr(self, "_crawl_max_pages", None),
                "max_depth": self.max_depth,
                "max_concurrent": self.max_concurrent,
                "requests_per_second": self.rate_limiter.requests_per_second,
                "min_delay": self.rate_limiter.min_delay,
                "respect_robots": self.robots is not None,
                "user_agent": self.user_agent,
                "rotate_user_agents": self.rotate_user_agents,
                "total_timeout": self.total_timeout,
                "proxies": len(self.proxies),  # not the addresses: passwords
                "cookies": self.use_cookies,
            },
            "stats": self.stats.get_stats(top=top_domains),
            "timeline": self.stats.timeline(timeline_buckets),
            "errors": self.get_error_stats(),
            "failed_pages": self.error_details,
            "blocked_pages": self.blocked_urls,
            "storage": storage_stats(self.storage),
            "sitemaps": self.sitemaps.get_stats(),
        }

    def export_to_json(self, filename: str | Path) -> Path:
        """Statistics of the last crawl as JSON (get_report())."""
        return export_to_json(self.get_report(), filename)

    def export_to_html_report(self, filename: str | Path) -> Path:
        """A self-contained HTML page with charts and tables of the last crawl."""
        return export_to_html(self.get_report(), filename)

    def _circuits_opened(self) -> int:
        if self.circuit_breaker is None:
            return 0
        circuits = self.circuit_breaker.get_stats().values()
        return sum(circuit["times_opened"] for circuit in circuits)

    async def _report_progress(self, bar: ProgressBar, interval: float):
        """Update the progress bar until cancelled.

        A line redrawn in place can change often; printed lines (output to a
        file) come every `interval` seconds not to flood it."""
        if bar.live:
            interval = min(interval, 0.25)
        while True:
            bar.update(self.get_crawl_stats())
            await asyncio.sleep(interval)

    async def _crawl_worker(self):
        queue = self._crawl_queue
        while (url := await queue.get_next()) is not None:
            depth = self._depths[url]
            # One User-Agent per page: robots.txt is checked for the same
            # User-Agent that will download the page.
            user_agent = self._next_user_agent()
            started = time.perf_counter()
            try:
                if not await self._robots_allows(url, user_agent):
                    self._block(url, user_agent)
                    continue
                self._start_page(url)
                page = await self._process_page(url, depth, user_agent)
            except Exception as e:
                error = describe_error(e)
                if not isinstance(e, CrawlerError):
                    # RetryStrategy has already logged download errors
                    logger.warning("Failed %s: %s", url, error)
                self.failed_urls[url] = error
                self.error_details[url] = self._error_details(url, depth, e)
                self.stats.record_page(
                    url, ok=False, seconds=time.perf_counter() - started
                )
                queue.mark_failed(url, error)
            else:
                logger.info("Done %s (depth %d)", url, depth)
                self.processed_urls[url] = (
                    page if self.keep_pages else self._page_summary(page)
                )
                self.stats.record_page(
                    url, ok=True, seconds=time.perf_counter() - started
                )
                if self.storage is not None:
                    await self._store(self.storage.save(page))
                queue.mark_processed(url)

    @staticmethod
    def _page_summary(page: dict) -> dict:
        return {key: page[key] for key in PAGE_SUMMARY_KEYS}

    @staticmethod
    async def _store(action) -> None:
        """Await a storage call; a failed write must not stop the crawl.

        The storage has already retried, logged and counted a StorageError
        (see storage.get_stats()); anything else is unexpected and logged
        here. The page stays in processed_urls either way.
        """
        try:
            await action
        except StorageError:
            pass
        except Exception:
            logger.exception("Saving failed, the crawl goes on")

    def _next_user_agent(self) -> str:
        if self.rotate_user_agents:
            return next(self._user_agent_cycle)
        return self.user_agent

    async def _enqueue_from_sitemaps(self, start_urls: list[str]) -> None:
        """Queue the pages from the sitemaps of every start URL's site.

        Sitemaps are taken from the Sitemap: lines of robots.txt, or
        /sitemap.xml if there are none (or robots.txt is not used). They are
        all loaded before the workers start: if the queue ran empty while a
        sitemap was still loading, the crawl would end too early.
        """
        origins = dict.fromkeys(
            f"{urlparse(url).scheme}://{urlparse(url).netloc}" for url in start_urls
        )
        for origin in origins:
            for sitemap_url in await self._find_sitemaps(origin):
                urls = await self.sitemaps.fetch_sitemap(sitemap_url)
                queued = sum(self._enqueue(url, depth=0) for url in urls)
                logger.info(
                    "Sitemap %s: %d URLs, %d queued", sitemap_url, len(urls), queued
                )

    async def _find_sitemaps(self, origin: str) -> list[str]:
        if self.robots is not None:
            await self.robots.fetch_robots(origin)
            listed = self.robots.get_sitemaps(origin)
            if listed:
                return listed
        return [origin + "/sitemap.xml"]

    async def _robots_allows(self, url: str, user_agent: str) -> bool:
        if self.robots is None:
            return True
        await self.robots.fetch_robots(url)  # once per site, then cached
        return self.robots.can_fetch(url, user_agent)

    def _block(self, url: str, user_agent: str):
        logger.info("Blocked by robots.txt for %s: %s", user_agent, url)
        self.blocked_urls[url] = user_agent
        self.stats.record_blocked(url)
        self._crawl_queue.mark_skipped(url, "robots.txt")

    def _start_page(self, url: str):
        """Count a page taken from the queue and enforce max_pages."""
        self.visited_urls.add(url)
        self._pages_started += 1
        if self._pages_started >= self._crawl_max_pages:
            # Drop everything still waiting; pages in progress finish.
            self._crawl_queue.shutdown(immediate=True)

    async def _process_page(self, url: str, depth: int, user_agent: str) -> dict:
        crawl_delay = 0.0
        if self.robots is not None:
            crawl_delay = self.robots.get_crawl_delay(user_agent, url)
        html, status_code, content_type = await self.retry_strategy.execute_with_retry(
            self._fetch_once, url, depth, user_agent, crawl_delay
        )
        page = await self._parse(html, url)
        page["status_code"] = status_code
        page["content_type"] = content_type
        page["crawled_at"] = datetime.now(timezone.utc)  # when it was downloaded
        page["depth"] = depth

        # Links must be queued before the page is marked done,
        # otherwise join() could return while new work is being added.
        if depth < self._crawl_max_depth:
            for link in page["links"]:
                self._enqueue(link, depth + 1)
        return page

    async def _parse(self, html: str, url: str) -> dict:
        if not self.parse_workers:
            return self.parser.parse(html, url)
        if self._parse_pool is None:
            self._parse_pool = ProcessPoolExecutor(self.parse_workers)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._parse_pool, _parse_page, html, url)

    async def _fetch_once(
        self, url: str, depth: int, user_agent: str, crawl_delay: float
    ) -> tuple[str, int, str]:
        """One download attempt; RetryStrategy calls it again on errors.

        Every attempt, a retry too, passes the circuit breaker, waits for
        the domain's turn in the rate limiter and takes a semaphore slot.
        Its timeouts grow with the attempt number.
        """
        domain = urlparse(url).netloc
        self._attempts[url] += 1
        attempt = self._attempts[url]
        timeout = self._make_timeout(attempt)
        # The circuit breaker goes first: a blocked domain should not even
        # take a rate limiter slot. Then wait for the domain's turn before
        # taking a semaphore slot, so a sleeping request does not block
        # other domains.
        async with self._circuit(domain):
            waited = await self.rate_limiter.acquire(domain, delay=crawl_delay)
            self.monitor.record_wait(waited)
            async with self.semaphores.acquire(url):
                logger.debug(
                    "Downloading %s (depth %d, attempt %d, timeout %s)",
                    url,
                    depth,
                    attempt,
                    "none" if timeout.total is None else f"{timeout.total:g} s",
                )
                self.monitor.record_request(domain)
                try:
                    html, status, content_type = await self.fetch_url(
                        url, user_agent, timeout=timeout
                    )
                except aiohttp.ClientResponseError as e:
                    self.stats.record_response(e.status)
                    if e.status == 429:
                        self._slow_down(domain, e)
                    raise
                except Exception as e:
                    # timeout, DNS, connection: counted by our error type
                    self.stats.record_no_response(type(classify_error(e) or e).__name__)
                    raise
                self.stats.record_response(status)
                return html, status, content_type

    def _circuit(self, domain: str):
        """The circuit breaker's context, or one that does nothing."""
        if self.circuit_breaker is None:
            return contextlib.nullcontext()
        return self.circuit_breaker.request(domain)

    def _slow_down(self, domain: str, error: Exception):
        """After HTTP 429 hold back every request to the domain.

        RetryStrategy only delays the request that got the error; without
        this the other workers would keep hitting the domain at full speed.
        """
        seconds = self.retry_strategy.get_delay(classify_error(error), 0)
        self.rate_limiter.pause(domain, seconds)
        logger.warning(
            "HTTP 429 from %s: pausing the domain for %.1f s", domain, seconds
        )

    def _error_details(self, url: str, depth: int, error: Exception) -> dict:
        return {
            "type": type(error).__name__,  # TransientError, PermanentError...
            "message": describe_error(error),
            "status": getattr(error, "status", None),
            "attempts": self._attempts[url],
            "depth": depth,
            # the original exception, e.g. ClientResponseError
            "cause": type(error.__cause__).__name__ if error.__cause__ else None,
        }

    def _enqueue(self, url: str, depth: int, check_patterns: bool = True) -> bool:
        """Queue a URL if it passes all filters; return True if queued."""
        url = self._canonical_url(url)
        if depth > self._crawl_max_depth:
            return False
        if url in self.visited_urls:
            return False
        if not self._is_allowed(url):
            return False
        if check_patterns and not self._matches_patterns(url):
            return False

        # Fair share between sites: the n-th URL of a domain gets priority -n,
        # so URLs of different domains come out of the queue in turns
        # (1st of each site, then 2nd of each site, ...). Within one domain
        # the order of discovery, and so breadth-first order, is kept.
        domain = urlparse(url).netloc
        priority = -self._queued_per_domain[domain]
        if not self._crawl_queue.add_url(url, priority=priority):
            return False  # already queued, or the crawl is stopping
        self._queued_per_domain[domain] += 1
        self._depths[url] = depth
        return True

    def _is_allowed(self, url: str) -> bool:
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return False
        if self._allowed_domains is not None:
            return parsed.netloc in self._allowed_domains
        return True

    def _matches_patterns(self, url: str) -> bool:
        """Apply exclude_patterns, then include_patterns."""
        if any(pattern.search(url) for pattern in self._exclude):
            return False
        if self._include:
            return any(pattern.search(url) for pattern in self._include)
        return True

    @staticmethod
    def _compile_patterns(
        patterns: str | re.Pattern | list | tuple | None, kind: str
    ) -> list[re.Pattern]:
        """Compile regex strings; reject invalid ones with a clear error."""
        if patterns is None:
            return []
        if isinstance(patterns, (str, re.Pattern)):
            patterns = [patterns]  # a single pattern instead of a list
        compiled = []
        for pattern in patterns:
            if isinstance(pattern, re.Pattern):
                compiled.append(pattern)
                continue
            if not isinstance(pattern, str):
                raise TypeError(
                    f"{kind} pattern must be str or re.Pattern, "
                    f"got {type(pattern).__name__}"
                )
            try:
                compiled.append(re.compile(pattern, re.IGNORECASE))
            except re.error as e:
                raise ValueError(f"Invalid {kind} pattern {pattern!r}: {e}") from e
        return compiled

    @staticmethod
    def _canonical_url(url: str) -> str:
        """
        "https://site.com" and "https://site.com/#top" both become
        "https://site.com/", so the same page is not crawled twice.
        """
        url = urldefrag(url.strip()).url
        parsed = urlparse(url)
        if not parsed.path:
            url = parsed._replace(path="/").geturl()
        return url

    async def fetch_url(
        self,
        url: str,
        user_agent: str | None = None,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> tuple[str, int, str]:
        """Download a page; return (html, status_code, content_type).

        content_type is the media type without parameters, e.g. "text/html"
        for "text/html; charset=utf-8". status_code is always 2xx: other
        statuses raise ClientResponseError.

        user_agent and timeout override the session's settings for this
        request only. Errors are aiohttp's own (ClientResponseError,
        TimeoutError, ...); RetryStrategy classifies them.
        """
        options = {}
        if user_agent:
            options["headers"] = {"User-Agent": user_agent}
        if timeout is not None:
            # Not timeout=None: for aiohttp that means "no timeout at all".
            options["timeout"] = timeout
        if len(self.proxies) > 1:
            options["proxy"] = next(self._proxy_cycle)
        async with self._get_session().get(url, **options) as resp:
            resp.raise_for_status()
            html = await resp.text()
            return html, resp.status, resp.content_type

    async def close(self):
        try:
            self._save_cookies()
            if self._session:
                await self._session.close()
            if self._parse_pool is not None:
                self._parse_pool.shutdown(cancel_futures=True)
                self._parse_pool = None
        finally:
            # Also after a failed crawl: close() writes what is still buffered.
            if self.storage is not None:
                await self._store(self.storage.close())


# What processed_urls keeps of a page with keep_pages=False.
PAGE_SUMMARY_KEYS = ("url", "title", "status_code", "depth", "crawled_at")


def _parse_page(html: str, url: str) -> dict:
    """HTMLParser.parse in a worker process (parse_workers > 0)."""
    global _worker_parser
    if _worker_parser is None:
        _worker_parser = HTMLParser()
    return _worker_parser.parse(html, url)


_worker_parser = None


HEADING_TAGS = [f"h{level}" for level in range(1, 7)]


class HTMLParser:
    _BAD_URL_CHARS = frozenset(" \t\r\n<>\"'")

    @staticmethod
    def _clean_text(text: str) -> str:
        """Collapse all whitespace, including non-breaking spaces, to single spaces."""
        return " ".join(text.split())

    def _normalize_url(self, base_url: str, href: str) -> str | None:
        """Return an absolute http(s) URL without #fragment, or None if unusable."""
        href = href.strip()
        if not href or href.startswith("#"):
            return None
        try:
            full_url = urljoin(base_url, href)
            parsed_url = urlparse(full_url)
        except ValueError:
            return None
        if parsed_url.scheme not in ("http", "https") or not parsed_url.netloc:
            return None
        if any(char in self._BAD_URL_CHARS for char in full_url):
            return None
        return urldefrag(full_url).url

    async def parse_html(self, html: str, url: str) -> dict:
        return self.parse(html, url)

    def parse(self, html: str, url: str) -> dict:
        """Title, text, links, ... of a page; parse_html() without async."""

        def empty_result():
            return {
                "url": url,
                "title": "",
                "text": "",
                "links": [],
                "metadata": {},
                "images": {},
                "headings": {},
                "tables": [],
                "lists": {},
            }

        if not isinstance(html, str) or not html.strip():
            logger.warning("Empty or invalid HTML for %s", url)
            return empty_result()

        try:
            soup = BeautifulSoup(html, "lxml")
        except Exception as e:
            logger.warning("Failed to parse HTML for %s: %r", url, e)
            return empty_result()

        links = self._safe_extract("links", url, [], self.extract_links, soup, url)
        text = self._safe_extract("text", url, "", self.extract_text, soup)
        title = self._safe_extract("title", url, "", self.extract_title, soup)
        metadata = self._safe_extract("metadata", url, {}, self.extract_metadata, soup)
        images = self._safe_extract("images", url, {}, self.extract_images, soup, url)
        headings = self._safe_extract("headings", url, {}, self.extract_headings, soup)
        tables = self._safe_extract("tables", url, [], self.extract_tables, soup)
        lists = self._safe_extract("lists", url, {}, self.extract_lists, soup)
        return {
            "url": url,
            "title": title,
            "text": text,
            "links": links,
            "metadata": metadata,
            "images": images,
            "headings": headings,
            "tables": tables,
            "lists": lists,
        }

    def _safe_extract(self, step: str, url: str, default, func, *args):
        try:
            return func(*args)
        except Exception as e:
            logger.warning("Parsing %s failed for %s: %r", step, url, e)
            return default

    def extract_title(self, soup: BeautifulSoup) -> str:
        title_tag = soup.find("title")
        return self._clean_text(title_tag.get_text()) if title_tag else ""

    def extract_links(
        self, soup: BeautifulSoup, base_url: str, internal_only: bool = False
    ) -> list[str]:
        links = []
        seen = set()
        base_netloc = urlparse(base_url).netloc
        for a in soup.find_all("a", href=True):
            full_url = self._normalize_url(base_url, a.get("href"))
            if not full_url or full_url in seen:
                continue
            if internal_only and urlparse(full_url).netloc != base_netloc:
                continue
            seen.add(full_url)
            links.append(full_url)
        return links

    def extract_text(self, soup: BeautifulSoup, selector: str = None) -> str:
        if selector:
            element = soup.select_one(selector)
            if element is None:
                return ""
            return self._clean_text(element.get_text(separator=" "))
        root = soup.body or soup
        return self._clean_text(root.get_text(separator=" "))

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        metadata = {
            "title": "",
            "description": "",
            "keywords": "",
        }
        for meta in soup.find_all("meta"):
            name = meta.get("name") or meta.get("property")
            content = meta.get("content")
            if name and content:
                metadata[name.lower()] = content
        metadata["title"] = self.extract_title(soup)
        return metadata

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> dict[str, str]:
        images = {}
        for img in soup.find_all("img", src=True):
            full_url = self._normalize_url(base_url, img.get("src"))
            if full_url:
                images[full_url] = self._clean_text(img.get("alt", ""))
        return images

    def extract_headings(self, soup: BeautifulSoup) -> dict[str, list[str]]:
        # One walk over the page for all six levels, not one per level.
        headings = {f"h{level}": [] for level in range(1, 7)}
        for h in soup.find_all(HEADING_TAGS):
            headings[h.name].append(self._clean_text(h.get_text(separator=" ")))
        return headings

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        tables = []
        for table in soup.find_all("table"):
            table_data = []
            for row in table.find_all("tr"):
                row_data = [
                    self._clean_text(cell.get_text(separator=" "))
                    for cell in row.find_all(["td", "th"])
                ]
                table_data.append(row_data)
            tables.append(table_data)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> dict[str, list[list[str]]]:
        lists = {"ul": [], "ol": []}
        for lst in soup.find_all(["ul", "ol"]):  # one walk for both kinds
            lists[lst.name].append(
                [
                    self._clean_text(li.get_text(separator=" "))
                    for li in lst.find_all("li", recursive=False)
                ]
            )
        return lists


class AdvancedCrawler(AsyncCrawler):
    """The whole crawler, set up by one settings file (day 7).

        crawler = AdvancedCrawler.from_config("config.yaml")
        await crawler.crawl()          # start URLs and limits from the file
        stats = crawler.get_stats()    # total_pages, successful, failed, ...
        crawler.export_to_html_report("report.html")
        await crawler.close()

    Everything of the previous days is AsyncCrawler; this class puts the
    settings (config.CrawlerConfig) on top of it:
    - the components are built from them: robots.txt, rate limits, retries,
      timeouts, circuit breaker, storages (output.files);
    - from_config() also sets up logging: the screen and a rotating file;
    - crawl() takes start URLs and limits from them, arguments override;
    - after a crawl the reports named in output.report_html / report_json
      are written.

    Also an async context manager: `async with` calls close() at the end.
    """

    def __init__(self, config: CrawlerConfig | None = None):
        self.config = config if config is not None else CrawlerConfig()
        self.config.validate()  # after set() the values were not checked
        try:
            super().__init__(**self.config.crawler_options())
        except ValueError as e:  # out of range, e.g. retry.max_retries: -1
            raise ConfigError(str(e)) from e

    @classmethod
    def from_config(
        cls,
        source: str | Path | dict | CrawlerConfig,
        configure_logging: bool = True,
    ) -> "AdvancedCrawler":
        """Build from a YAML/JSON file, a dict of settings or a CrawlerConfig.

        configure_logging: apply the logging settings (config.setup_logging).
        It replaces the handlers of the root logger: pass False in a program
        that sets up logging itself. Raises ConfigError on bad settings.
        """
        if isinstance(source, CrawlerConfig):
            config = source
        elif isinstance(source, dict):
            config = CrawlerConfig.from_dict(source)
        else:
            config = load_config(source)
        if configure_logging:
            setup_logging(config.logging)
        return cls(config)

    async def crawl(
        self, start_urls: list[str] | None = None, **options
    ) -> dict[str, dict]:
        """Crawl with the settings; arguments override them.

        start_urls: instead of the settings' start_urls. options: other
        arguments of AsyncCrawler.crawl(), e.g. max_pages=10. The reports
        from the settings are written at the end, also after an error or
        Ctrl+C: they show what was done until then.
        """
        settings = self.config
        if start_urls is not None:
            settings = dataclasses.replace(settings, start_urls=list(start_urls))
        kwargs = settings.crawl_kwargs() | options
        try:
            return await super().crawl(**kwargs)
        finally:
            try:
                self.save_reports()
            except Exception:  # must not hide why the crawl stopped
                logger.exception("Could not write the reports")

    def get_stats(self, top: int = 10) -> dict:
        """Statistics of the last crawl: total_pages, successful, failed,
        blocked, success_rate, status_codes, pages_per_sec, top_domains, ...
        (see CrawlerStats.get_stats) and storage: records saved per file
        (None without storages)."""
        stats = self.stats.get_stats(top)
        stats["storage"] = storage_stats(self.storage)
        return stats

    def save_reports(self) -> list[Path]:
        """Write the reports named in output.report_html / report_json."""
        output = self.config.output
        paths = []
        if output.report_html:
            paths.append(self.export_to_html_report(output.report_html))
        if output.report_json:
            paths.append(self.export_to_json(output.report_json))
        return paths

    async def __aenter__(self) -> "AdvancedCrawler":
        return self

    async def __aexit__(self, *exc_info) -> None:
        await self.close()


# ============================================================================
# Command line
#
# Command line interface of the crawler (day 7).
#
#     python main.py                 # examples of commands
#     python main.py --help          # every option
#     python main.py --urls https://quotes.toscrape.com --max-pages 20 --output pages.db
#
# Settings come from three places; a later one wins: defaults, the --config
# file, command line options.
# ============================================================================


EXAMPLES = """\
Examples:

  Crawl a site (up to 100 pages):
    {prog} --urls https://quotes.toscrape.com

  Crawl 20 pages and save them to SQLite:
    {prog} --urls https://quotes.toscrape.com --max-pages 20 --output pages.db

  Politely: obey robots.txt and make at most 2 requests a second:
    {prog} --urls https://quotes.toscrape.com --respect-robots --rate-limit 2

  Through a proxy, keeping cookies between runs:
    {prog} --urls https://quotes.toscrape.com --proxy http://127.0.0.1:3128 --cookies-file cookies.json

  Take page addresses from sitemap.xml and stay on the start sites:
    {prog} --urls https://webscraper.io --sitemap --same-domain

  Save to several formats and make an HTML report:
    {prog} --urls https://quotes.toscrape.com --output pages.jsonl --output pages.csv --report report.html

  Create a settings file that explains every setting, then run with it:
    {prog} --init-config config.yaml
    {prog} --config config.yaml

  Write a detailed log (every download attempt) to a file:
    {prog} --urls https://quotes.toscrape.com --log-file crawler.log --log-file-level DEBUG

  See the settings a crawl would use, without running it:
    {prog} --config config.yaml --max-pages 10 --show-config

All options: {prog} --help
"""


def build_parser(prog: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog=prog,
        usage="%(prog)s --urls URL [options]   or   %(prog)s --config FILE",
        add_help=False,
        description="Asynchronous web crawler: walks sites, saves pages, "
        "makes a report. Command line options win over the --config file.",
        epilog=EXAMPLES.format(prog=prog),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser._optionals.title = "Help"
    parser.add_argument("-h", "--help", action="help", help="show this help")
    # Every option defaults to None: "not given", so the config file value stays.
    what = parser.add_argument_group("What to crawl")
    what.add_argument("--urls", nargs="+", metavar="URL", help="start addresses")
    what.add_argument("--config", metavar="FILE", help="settings file, .yaml or .json")
    what.add_argument(
        "--sitemap",
        action=argparse.BooleanOptionalAction,
        help="add the pages from sitemap.xml of the start sites",
    )
    what.add_argument(
        "--same-domain",
        action=argparse.BooleanOptionalAction,
        help="follow links only within the start sites",
    )
    what.add_argument(
        "--include",
        action="append",
        metavar="REGEX",
        help="crawl only links that contain this (regular expression); repeatable",
    )
    what.add_argument(
        "--exclude",
        action="append",
        metavar="REGEX",
        help="skip links that contain this; repeatable",
    )

    limits = parser.add_argument_group("Limits")
    limits.add_argument(
        "--max-pages", type=positive_int, metavar="N", help="at most N pages (100)"
    )
    limits.add_argument(
        "--max-depth",
        type=non_negative_int,
        metavar="N",
        help="depth: clicks from a start page (3)",
    )
    limits.add_argument(
        "--concurrency",
        type=positive_int,
        metavar="N",
        help="pages downloaded at the same time (10)",
    )
    limits.add_argument(
        "--parse-workers",
        type=non_negative_int,
        metavar="N",
        help="parse HTML in N processes (0): faster on big crawls",
    )
    limits.add_argument(
        "--timeout",
        type=positive_float,
        metavar="SEC",
        help="timeout of one download, seconds (30)",
    )

    polite = parser.add_argument_group("Politeness")
    polite.add_argument(
        "--respect-robots",
        action=argparse.BooleanOptionalAction,
        help="obey robots.txt",
    )
    polite.add_argument(
        "--rate-limit",
        type=positive_float,
        metavar="RPS",
        help="requests per second to one site",
    )
    polite.add_argument("--user-agent", metavar="TEXT", help="User-Agent header")

    session = parser.add_argument_group("Proxy and session")
    session.add_argument(
        "--proxy",
        action="append",
        metavar="URL",
        help="go through a proxy http://[user:password@]host:port; "
        "repeatable, then they take turns",
    )
    session.add_argument(
        "--header",
        action="append",
        type=header,
        metavar='"NAME: VALUE"',
        help='add a header to requests, e.g. "Accept-Language: en"',
    )
    session.add_argument(
        "--cookies-file",
        metavar="FILE",
        help="keep cookies in a file: the next run continues the same session",
    )
    session.add_argument(
        "--cookies",
        action=argparse.BooleanOptionalAction,
        help="accept and send cookies like a browser (yes)",
    )

    results = parser.add_argument_group("Results")
    formats = ", ".join(
        f"{ext} ({about})" for ext, (about, _) in STORAGE_FORMATS.items()
    )
    results.add_argument(
        "--output",
        action="append",
        metavar="FILE",
        help=f"where to save the pages; the extension picks the format: {formats}; repeatable",
    )
    results.add_argument(
        "--report", metavar="FILE.html", help="HTML report with charts"
    )
    results.add_argument("--stats", metavar="FILE.json", help="statistics as JSON")

    output = parser.add_argument_group("Logs and output")
    output.add_argument(
        "--log-level",
        type=str.upper,
        choices=LEVELS,
        help="what to print on screen (WARNING)",
    )
    output.add_argument(
        "--log-file",
        metavar="FILE",
        help="write a detailed log to a file; at 10 MB it is renamed "
        "to FILE.1 and a new one starts, 3 old ones are kept",
    )
    output.add_argument(
        "--log-file-level",
        type=str.upper,
        choices=LEVELS,
        help="what to write to the file (INFO; DEBUG: every download attempt)",
    )
    output.add_argument(
        "--quiet",
        action="store_true",
        help="do not show progress (bar, speed, time left)",
    )

    config = parser.add_argument_group("Settings file")
    config.add_argument(
        "--init-config",
        metavar="FILE",
        help="create a settings file that explains every setting, and exit",
    )
    config.add_argument(
        "--show-config",
        action="store_true",
        help="show the final settings and exit without crawling",
    )
    return parser


def header(text: str) -> tuple[str, str]:
    name, colon, value = text.partition(":")
    if not colon or not name.strip():
        raise argparse.ArgumentTypeError(
            f'must be "Name: value", e.g. "Accept-Language: en", not {text!r}'
        )
    return name.strip(), value.strip()


def positive_int(text: str) -> int:
    return _number(text, int, lambda n: n > 0, "a whole number above 0")


def non_negative_int(text: str) -> int:
    return _number(text, int, lambda n: n >= 0, "a whole number, 0 or more")


def positive_float(text: str) -> float:
    return _number(text, float, lambda n: n > 0, "a number above 0")


def _number(text, kind, ok, expected):
    try:
        value = kind(text)
    except ValueError:
        value = None
    if value is None or not ok(value):
        raise argparse.ArgumentTypeError(f"must be {expected}, not {text!r}")
    return value


# argparse option -> setting in the config
OVERRIDES = {
    "urls": "start_urls",
    "sitemap": "crawl.use_sitemap",
    "same_domain": "crawl.same_domain_only",
    "include": "filters.include",
    "exclude": "filters.exclude",
    "max_pages": "crawl.max_pages",
    "max_depth": "crawl.max_depth",
    "concurrency": "crawl.max_concurrent",
    "parse_workers": "crawl.parse_workers",
    "timeout": "timeouts.total",
    "respect_robots": "politeness.respect_robots",
    "rate_limit": "politeness.rate_limit",
    "user_agent": "politeness.user_agent",
    "proxy": "session.proxies",
    "cookies_file": "session.cookies_file",
    "cookies": "session.use_cookies",
    "output": "output.files",
    "report": "output.report_html",
    "stats": "output.report_json",
    "log_level": "logging.console_level",
    "log_file": "logging.file",
    "log_file_level": "logging.level",
}


def make_config(args: argparse.Namespace) -> CrawlerConfig:
    config = load_config(args.config) if args.config else CrawlerConfig()
    for option, setting in OVERRIDES.items():
        value = getattr(args, option)
        if value is not None:
            config.set(setting, value)
    if args.quiet:
        config.set("crawl.progress_interval", None)
    if args.header:  # added to the headers of the file
        config.set("session.headers", config.session.headers | dict(args.header))
    # The command line never looks at the pages themselves (they go to
    # --output files), so it does not keep them in memory.
    config.set("output.keep_pages", False)
    return config.validate()  # the options may break what the file had right


async def run(config: CrawlerConfig) -> int:
    crawler = AdvancedCrawler(config)
    print(
        f"Crawling {', '.join(config.start_urls)}: up to {config.crawl.max_pages} pages, "
        f"depth {config.crawl.max_depth}"
    )
    async with crawler:  # close() also on Ctrl+C: writes what is buffered
        await crawler.crawl()  # and the reports from the settings

    stats = crawler.get_stats()
    print(
        f"\nDone in {stats['elapsed']:.1f} s: {stats['total_pages']} pages processed, "
        f"{stats['successful']} successful, {stats['failed']} failed, "
        f"{stats['blocked']} blocked by robots.txt"
    )
    # What really got written: a file can fail (disk full, locked) while the
    # crawl goes on.
    for name, saved in (stats["storage"] or {}).items():
        line = f"{name}: {saved['saved']} pages saved"
        if saved["failed"]:
            line += f", {saved['failed']} NOT saved (see the log)"
        print(line)
    if not config.output.files:
        print("Pages were not saved: add --output pages.jsonl")
    if config.output.report_html:
        print(f"Report: {config.output.report_html}")
    if config.output.report_json:
        print(f"Statistics: {config.output.report_json}")
    return 0 if stats["successful"] else 1


def main(argv: list[str] | None = None) -> int:
    _utf8_output()
    argv = sys.argv[1:] if argv is None else argv
    prog = _prog_name()
    if not argv:
        print(EXAMPLES.format(prog=prog))
        return 0
    args = build_parser(prog).parse_args(argv)  # exits with a message on errors

    try:
        if args.init_config:
            path = write_template(args.init_config)
            print(f"Created the settings file {path}.")
            print(f"Edit it and run: {prog} --config {path}")
            return 0
        config = make_config(args)
        if args.show_config:
            print(
                yaml.safe_dump(config.to_dict(), sort_keys=False, allow_unicode=True),
                end="",
            )
            return 0
        if not config.start_urls:
            raise ConfigError(
                "no start addresses: add --urls or start_urls to the settings file"
            )
        setup_logging(config.logging)
        return asyncio.run(run(config))
    except ConfigError as e:
        print(f"Error in settings: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print(
            "\nStopped (Ctrl+C). The pages downloaded so far are saved.",
            file=sys.stderr,
        )
        return 130


def _prog_name() -> str:
    script = Path(sys.argv[0])
    return f"python {script.as_posix()}" if script.suffix == ".py" else "python main.py"


def _utf8_output() -> None:
    # Page titles and URLs can be in any language: printing them must not fail
    # when output goes to a file or a pipe in a narrow Windows code page.
    for stream in (sys.stdout, sys.stderr):
        if not stream.isatty() and (stream.encoding or "").lower() not in (
            "utf-8",
            "utf8",
        ):
            stream.reconfigure(encoding="utf-8")


if __name__ == "__main__":
    raise SystemExit(main())
