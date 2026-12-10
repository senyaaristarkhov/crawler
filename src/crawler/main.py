import asyncio
import contextlib
import itertools
import json
import logging
import re
import time
from datetime import datetime, timezone
from collections import Counter
from pathlib import Path

import aiofiles
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urldefrag, urljoin, urlparse
from circuit_breaker import CircuitBreaker
from errors import (
    CrawlerError,
    NetworkError,
    RateLimitError,
    ServerError,
    TransientError,
    classify_error,
    describe_error,
)
from retry import RetryPolicy, RetryStrategy
from utils import (
    CrawlerQueue,
    RateLimiter,
    RequestMonitor,
    RobotsParser,
    SemaphoreManager,
)
from data_storage import (
    CSVStorage,
    DataStorage,
    JSONStorage,
    MultiStorage,
    SQLiteStorage,
    StorageError,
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

    DEFAULT_USER_AGENT = "AsyncCrawler/1.0"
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
        """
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
        self.total_timeout = total_timeout
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.timeout_growth = timeout_growth
        self.circuit_breaker = circuit_breaker
        self.monitor = RequestMonitor()
        self._attempts: Counter[str] = Counter()  # download attempts per URL

        # Crawl state, reset by every crawl() call
        self.visited_urls: set[str] = set()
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
                headers={"User-Agent": self.user_agent},
            )
        return self._session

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
    ) -> dict[str, dict]:
        """Crawl from start_urls following links, breadth-first.

        exclude_patterns / include_patterns are regular expressions searched
        anywhere in a found link (case-insensitive). A link matching any
        exclude pattern is skipped. If include_patterns is given, a link must
        match at least one of them. Exclude wins over include. Start URLs are
        not checked against the patterns.

        If exclude_patterns is None, DEFAULT_EXCLUDE_PATTERNS is used to skip
        links to files (pdf, images, archives, ...). Pass [] to disable it.

        Progress is printed every progress_interval seconds; None disables it.

        Returns processed_urls: {url: parsed page}. Pages that failed are
        in failed_urls, pages forbidden by robots.txt are in blocked_urls
        (they do not count towards max_pages), every page that was fetched
        is in visited_urls.
        """
        if exclude_patterns is None:
            exclude_patterns = self.DEFAULT_EXCLUDE_PATTERNS
        self._exclude = self._compile_patterns(exclude_patterns, "exclude")
        self._include = self._compile_patterns(include_patterns, "include")

        self._crawl_max_depth = self.max_depth
        self._crawl_max_pages = max_pages
        self._pages_started = 0
        self._crawl_started_at = time.perf_counter()
        self._crawl_queue = CrawlerQueue()
        self._depths: dict[str, int] = {}
        self._queued_per_domain: Counter[str] = Counter()
        self.visited_urls = set()
        self.processed_urls = {}
        self.failed_urls = {}
        self.blocked_urls = {}
        self.error_details = {}
        self.monitor = RequestMonitor()
        self._attempts = Counter()
        self.retry_strategy.reset_stats()
        if self.robots is not None:
            # robots.txt is downloaded through our session (connections,
            # User-Agent); the session is created here, inside the loop.
            self.robots.session = self._get_session()

        start_urls = [self._canonical_url(url) for url in start_urls]
        self._allowed_domains = (
            {urlparse(url).netloc for url in start_urls} if same_domain_only else None
        )
        for url in start_urls:
            if not self._enqueue(url, depth=0, check_patterns=False):
                logger.warning("Start URL skipped: %s", url)

        async with asyncio.TaskGroup() as tg:
            for _ in range(self.max_concurrent):
                tg.create_task(self._crawl_worker())
            progress = None
            if progress_interval is not None:
                progress = tg.create_task(self._report_progress(progress_interval))
            await self._crawl_queue.join()
            self._crawl_queue.shutdown()
            if progress is not None:
                progress.cancel()  # its loop never ends by itself

        if progress_interval is not None:
            print(self._format_progress(), flush=True)  # final line
        if self.storage is not None:
            # Write the last, incomplete batch: the data is on disk when
            # crawl() returns, even if close() is never called.
            await self._store(self.storage.flush())
        return self.processed_urls

    def get_crawl_stats(self) -> dict:
        """Current crawl statistics, also used for the progress line."""
        queue_stats = self._crawl_queue.get_stats()
        elapsed = time.perf_counter() - self._crawl_started_at
        done = queue_stats["processed"] + queue_stats["failed"]
        return {
            "processed": queue_stats["processed"],
            "failed": queue_stats["failed"],
            "blocked": len(self.blocked_urls),
            "queued": queue_stats["queued"],
            "in_progress": queue_stats["in_progress"],
            "active_requests": self.semaphores.get_stats()["active"],
            "elapsed": elapsed,
            "pages_per_sec": done / elapsed if elapsed > 0 else 0.0,
            "retries": self.retry_strategy.stats.retries,
            # requests, current_rps, avg_rps, avg_interval, min_interval,
            # avg_wait (see RequestMonitor)
            **self.monitor.get_stats(),
            # saved, failed, batches, write_errors, buffered (see DataStorage)
            "storage": self.storage.get_stats() if self.storage else None,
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

    def _circuits_opened(self) -> int:
        if self.circuit_breaker is None:
            return 0
        circuits = self.circuit_breaker.get_stats().values()
        return sum(circuit["times_opened"] for circuit in circuits)

    def _format_progress(self) -> str:
        s = self.get_crawl_stats()
        return (
            f"processed: {s['processed']} | queued: {s['queued']} | "
            f"in progress: {s['in_progress']} "
            f"(downloading: {s['active_requests']}) | "
            f"errors: {s['failed']} | blocked: {s['blocked']} | "
            f"{s['current_rps']:.1f} req/s | "
            f"avg interval: {self._format_seconds(s['avg_interval'])} | "
            f"{s['elapsed']:.1f} s"
        )

    @staticmethod
    def _format_seconds(seconds: float | None) -> str:
        return "-" if seconds is None else f"{seconds:.2f} s"

    async def _report_progress(self, interval: float):
        """Print the progress line every `interval` seconds until cancelled."""
        while True:
            await asyncio.sleep(interval)
            print(self._format_progress(), flush=True)

    async def _crawl_worker(self):
        queue = self._crawl_queue
        while (url := await queue.get_next()) is not None:
            depth = self._depths[url]
            # One User-Agent per page: robots.txt is checked for the same
            # User-Agent that will download the page.
            user_agent = self._next_user_agent()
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
                queue.mark_failed(url, error)
            else:
                logger.info("Done %s (depth %d)", url, depth)
                self.processed_urls[url] = page
                if self.storage is not None:
                    await self._store(self.storage.save(page))
                queue.mark_processed(url)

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

    async def _robots_allows(self, url: str, user_agent: str) -> bool:
        if self.robots is None:
            return True
        await self.robots.fetch_robots(url)  # once per site, then cached
        return self.robots.can_fetch(url, user_agent)

    def _block(self, url: str, user_agent: str):
        logger.info("Blocked by robots.txt for %s: %s", user_agent, url)
        self.blocked_urls[url] = user_agent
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
        page = await self.parser.parse_html(html, url)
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
                logger.info(
                    "Downloading %s (depth %d, attempt %d, timeout %s)",
                    url,
                    depth,
                    attempt,
                    "none" if timeout.total is None else f"{timeout.total:g} s",
                )
                self.monitor.record_request(domain)
                try:
                    return await self.fetch_url(url, user_agent, timeout=timeout)
                except aiohttp.ClientResponseError as e:
                    if e.status == 429:
                        self._slow_down(domain, e)
                    raise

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
        async with self._get_session().get(url, **options) as resp:
            resp.raise_for_status()
            html = await resp.text()
            return html, resp.status, resp.content_type

    async def close(self):
        try:
            if self._session:
                await self._session.close()
        finally:
            # Also after a failed crawl: close() writes what is still buffered.
            if self.storage is not None:
                await self._store(self.storage.close())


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
        headings = {}
        for level in range(1, 7):
            tag = f"h{level}"
            headings[tag] = [
                self._clean_text(h.get_text(separator=" ")) for h in soup.find_all(tag)
            ]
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
        for list_type in ["ul", "ol"]:
            for lst in soup.find_all(list_type):
                list_items = [
                    self._clean_text(li.get_text(separator=" "))
                    for li in lst.find_all("li", recursive=False)
                ]
                lists[list_type].append(list_items)
        return lists


CRAWL_DEMO_START_URLS = [
    "https://quotes.toscrape.com/",
    "https://books.toscrape.com/",
]
RESULTS_DIR = Path(__file__).resolve().parents[2] / "data"


async def save_results(path: Path, data: dict) -> None:
    """Write data as pretty JSON without blocking the event loop."""
    path.parent.mkdir(parents=True, exist_ok=True)
    async with aiofiles.open(path, "w", encoding="utf-8") as f:
        await f.write(
            json.dumps(data, ensure_ascii=False, indent=2, default=_json_default)
        )


def _json_default(value):
    """Pages hold crawled_at as a datetime; JSON gets an ISO string."""
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


async def demo_day3():
    """Day 3 demo: crawl sites with a depth limit, live progress, saving."""
    logging.basicConfig(
        level=logging.WARNING,  # INFO lines would drown the progress output
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    crawler = AsyncCrawler(max_concurrent=10, max_depth=2)
    print(f"Start URLs: {', '.join(CRAWL_DEMO_START_URLS)}")
    print(f"max_depth={crawler.max_depth}, max_pages=50, same_domain_only\n")
    try:
        results = await crawler.crawl(
            start_urls=CRAWL_DEMO_START_URLS,
            max_pages=50,
            same_domain_only=True,
        )
    finally:
        await crawler.close()
    stats = crawler.get_crawl_stats()

    path = RESULTS_DIR / f"crawl_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": CRAWL_DEMO_START_URLS,
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": 50,
                "same_domain_only": True,
            },
            "stats": stats,
            "pages": results,
            "failed": crawler.failed_urls,
            "visited": sorted(crawler.visited_urls),
        },
    )

    by_depth = Counter(page["depth"] for page in results.values())
    by_domain = Counter(urlparse(url).netloc for url in results)
    print("\n=== Crawl summary ===")
    print(f"Processed:   {len(results)} pages")
    print(f"Failed:      {len(crawler.failed_urls)}")
    for url, error in crawler.failed_urls.items():
        print(f"  {url}: {error}")
    print(f"By depth:    {dict(sorted(by_depth.items()))}")
    print(f"By site:     {dict(by_domain)}")
    print(f"Links found: {sum(len(p['links']) for p in results.values())}")
    print(
        f"Time:        {stats['elapsed']:.1f} s, "
        f"{stats['pages_per_sec']:.1f} pages/s"
    )
    print(f"Saved to:    {path}")


# --- Day 4: politeness demo ------------------------------------------------

# Its robots.txt forbids /lessons/ and /faq/, and the home page links there.
POLITE_DEMO_START_URL = "https://www.scrapethissite.com/"
POLITE_DEMO_MAX_PAGES = 20


async def demo_day4():
    """Day 4 demo: robots.txt, rate limiting and delay statistics."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        requests_per_second=2.0,  # 2 requests per second
        respect_robots=True,
        min_delay=0.5,  # at least 0.5 s between requests
        user_agent="MyBot/1.0",
    )
    expected = max(1 / 2.0, 0.5)
    print(f"Start URL: {POLITE_DEMO_START_URL}")
    print(
        f"User-Agent: {crawler.user_agent}, 2 req/s, min_delay 0.5 s, "
        f"max_pages={POLITE_DEMO_MAX_PAGES}\n"
    )
    try:
        results = await crawler.crawl(
            start_urls=[POLITE_DEMO_START_URL],
            max_pages=POLITE_DEMO_MAX_PAGES,
            same_domain_only=True,
        )
        robots = await crawler.robots.fetch_robots(POLITE_DEMO_START_URL)
    finally:
        await crawler.close()
    stats = crawler.get_crawl_stats()

    print("\n=== robots.txt ===")
    print(f"{robots['robots_url']}: HTTP {robots['status']}, {robots['mode']}")
    for group in robots["groups"]:
        rules = ", ".join(
            f"{'Allow' if rule['allow'] else 'Disallow'} {rule['path']}"
            for rule in group["rules"]
        )
        print(f"  User-agent {', '.join(group['user_agents'])}: {rules or '-'}")
    crawl_delay = crawler.robots.get_crawl_delay(
        crawler.user_agent, POLITE_DEMO_START_URL
    )
    print(f"  Crawl-delay for {crawler.user_agent}: {crawl_delay or 'not set'}")

    print("\n=== Blocked by robots.txt ===")
    for url, user_agent in crawler.blocked_urls.items():
        print(f"  {url} ({user_agent})")
    if not crawler.blocked_urls:
        print("  none")

    fmt = AsyncCrawler._format_seconds
    print("\n=== Crawl summary ===")
    print(f"Processed:     {len(results)} pages")
    print(f"Failed:        {len(crawler.failed_urls)}")
    for url, error in crawler.failed_urls.items():
        print(f"  {url}: {error}")
    print(f"Blocked:       {stats['blocked']}")
    print(f"Requests:      {stats['requests']} (retries: {stats['retries']})")
    print(f"Average speed: {stats['avg_rps']:.2f} req/s")
    print(
        f"Interval:      avg {fmt(stats['avg_interval'])}, "
        f"min {fmt(stats['min_interval'])} (expected >= {expected:.2f} s)"
    )
    print(f"Rate limiter:  avg wait {fmt(stats['avg_wait'])} per request")
    print(f"Time:          {stats['elapsed']:.1f} s")

    path = RESULTS_DIR / f"crawl_day4_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": [POLITE_DEMO_START_URL],
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": POLITE_DEMO_MAX_PAGES,
                "requests_per_second": 2.0,
                "min_delay": 0.5,
                "user_agent": crawler.user_agent,
            },
            "robots": robots,
            "stats": stats,
            "pages": results,
            "failed": crawler.failed_urls,
            "blocked": crawler.blocked_urls,
        },
    )
    print(f"Saved to:      {path}")


# --- Day 5: errors and retries demo ------------------------------------------

# httpbin.org answers with any status we ask for; each URL shows one case.
ERROR_DEMO_URLS = {
    "https://httpbin.org/status/404": "404: permanent, no retries",
    "https://httpbin.org/status/403": "403: permanent, no retries",
    "https://httpbin.org/status/500": "500: ServerError, only 1 retry",
    "https://httpbin.org/status/503": "503: retried until retries run out",
    "https://httpbin.org/status/429": "429: longer pauses, the domain slows down",
    "https://httpbin.org/status/503,200": "503 or 200 at random: may succeed on a retry",
    "https://httpbin.org/delay/3": "answers in 3 s: timeout, then a longer timeout works",
    "https://no-such-site.invalid/": "DNS error: NetworkError, 2 retries",
    "https://quotes.toscrape.com/": "a normal site: no errors",
}
ERROR_DEMO_MAX_PAGES = 20


def demo_retry_strategy() -> RetryStrategy:
    """The strategy from the task, with short pauses so the demo is quick."""
    return RetryStrategy(
        max_retries=3,
        backoff_factor=2.0,
        retry_on=[TransientError, NetworkError],
        base_delay=0.5,  # 0.5, 1, 2 s
        policies={
            RateLimitError: RetryPolicy(base_delay=1.0),  # 1, 2, 4 s
            ServerError: RetryPolicy(max_retries=1),
            NetworkError: RetryPolicy(max_retries=2),
        },
    )


async def demo_day5():
    """Day 5 demo: error types, retries, error statistics and a report."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    # Show "Result for ...: success after N retries" lines too.
    logging.getLogger("retry").setLevel(logging.INFO)
    logging.getLogger("circuit_breaker").setLevel(logging.INFO)

    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=1,
        retry_strategy=demo_retry_strategy(),
        total_timeout=2.0,  # /delay/3 fails at first...
        timeout_growth=2.5,  # ...and gets 5 s on the retry
        circuit_breaker=CircuitBreaker(
            failure_rate=0.6, window=8, min_requests=5, recovery_time=3.0
        ),
    )
    try:
        # 1. RetryStrategy on its own, as in the task.
        print("=== execute_with_retry(crawler.fetch_url, url) ===")
        url = "https://httpbin.org/status/503,200"
        strategy = demo_retry_strategy()
        try:
            await strategy.execute_with_retry(crawler.fetch_url, url)
            print(f"{url}: loaded after {strategy.stats.retries} retries\n")
        except CrawlerError as e:
            print(f"{url}: failed, {type(e).__name__} ({e})\n")

        # 2. A crawl over URLs with different errors.
        print("=== Crawl ===")
        for url, case in ERROR_DEMO_URLS.items():
            print(f"  {url:40} {case}")
        print()
        results = await crawler.crawl(
            start_urls=list(ERROR_DEMO_URLS),
            max_pages=ERROR_DEMO_MAX_PAGES,
            same_domain_only=True,
            progress_interval=None,
        )
    finally:
        await crawler.close()

    errors = crawler.get_error_stats()
    fmt = AsyncCrawler._format_seconds
    print("\n=== Error statistics ===")
    print(f"Pages:            {len(results)} loaded, {len(crawler.failed_urls)} failed")
    print(
        f"Download calls:   {errors['calls']} "
        f"({errors['succeeded']} succeeded, {errors['failed']} failed)"
    )
    print("Errors by type:   (every failed attempt)")
    for name, count in sorted(errors["errors_by_type"].items()):
        print(f"  {name:20} {count}")
    print(f"Retries:          {errors['retries']}")
    print(f"Successful after a retry: {errors['succeeded_after_retry']}")
    print(f"Average retry:    {fmt(errors['avg_retry_time'])} (pause + attempt)")
    print(f"Circuits opened:  {errors['circuits_opened']}")
    print("Permanent errors:")
    for url, error in errors["permanent_errors"].items():
        print(f"  {url}: {error}")
    print("Failed pages:")
    for url, details in crawler.error_details.items():
        print(
            f"  {url}: {details['type']} ({details['message']}), "
            f"{details['attempts']} attempt(s)"
        )

    path = RESULTS_DIR / f"errors_{time.strftime('%Y%m%d_%H%M%S')}.json"
    await save_results(
        path,
        {
            "start_urls": ERROR_DEMO_URLS,
            "settings": {
                "max_depth": crawler.max_depth,
                "max_pages": ERROR_DEMO_MAX_PAGES,
                "total_timeout": crawler.total_timeout,
                "timeout_growth": crawler.timeout_growth,
            },
            "error_stats": errors,
            "errors": crawler.error_details,
            "loaded": sorted(results),
        },
    )
    print(f"\nReport saved to:  {path}")


# --- Day 6: saving data demo ---------------------------------------------------

STORAGE_DEMO_START_URL = "https://quotes.toscrape.com/"
STORAGE_DEMO_MAX_PAGES = 30


def file_size(path: Path) -> str:
    size = path.stat().st_size if path.exists() else 0
    return f"{size / 1024:.1f} KB"


async def demo_day6():
    """Day 6 demo: one crawl saved to JSON Lines, JSON, CSV and SQLite."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("data_storage").setLevel(logging.INFO)  # write errors

    out = RESULTS_DIR / f"day6_{time.strftime('%Y%m%d_%H%M%S')}"
    storages = {
        "JSON Lines": JSONStorage(out / "pages.jsonl", batch_size=10),
        "JSON": JSONStorage(out / "pages.json", indent=2, batch_size=10),
        "CSV": CSVStorage(out / "pages.csv", batch_size=10),
        "SQLite": SQLiteStorage(out / "pages.db", batch_size=10),
    }
    db = storages["SQLite"]

    # 1. Crawl once; every page goes to all four files.
    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        requests_per_second=5.0,
        storage=MultiStorage(*storages.values()),
    )
    print(f"Crawling {STORAGE_DEMO_START_URL}, max_pages={STORAGE_DEMO_MAX_PAGES}")
    try:
        results = await crawler.crawl(
            start_urls=[STORAGE_DEMO_START_URL],
            max_pages=STORAGE_DEMO_MAX_PAGES,
            same_domain_only=True,
        )
    finally:
        await crawler.close()  # writes the last batches, closes the files

    # 2. What was written.
    print(f"\n=== Saved to {out} ===")
    print(f"Crawled pages: {len(results)}")
    print(
        f"{'format':12} {'file':12} {'saved':>6} {'batches':>8} {'errors':>7} {'size':>9}"
    )
    for name, storage in storages.items():
        stats = storage.get_stats()
        print(
            f"{name:12} {storage.path.name:12} {stats['saved']:>6} "
            f"{stats['batches']:>8} {stats['write_errors']:>7} "
            f"{file_size(storage.path):>9}"
        )

    # 3. Reading back: every format gives the same records.
    print("\n=== Reading back ===")
    records = {}
    for name, storage in storages.items():
        records[name] = {record["url"]: record async for record in storage.read()}
        print(f"{name:12} {len(records[name])} records")
    reference = records["SQLite"]
    same = all(found == reference for found in records.values())
    print(f"All formats hold the same data: {'yes' if same else 'NO'}")

    # 4. Statistics over the saved data.
    pages = list(reference.values())
    if not pages:
        return
    times = sorted(page["crawled_at"] for page in pages)
    links = [link for page in pages for link in page["links"]]
    print("\n=== Saved data ===")
    print(f"Pages:          {len(pages)}")
    print(f"Content types:  {dict(Counter(p['content_type'] for p in pages))}")
    print(f"Status codes:   {dict(Counter(p['status_code'] for p in pages))}")
    print(f"Text:           {sum(len(p['text']) for p in pages)} chars")
    print(f"Links:          {len(links)} ({len(set(links))} unique)")
    print(f"Crawled:        {times[0]:%H:%M:%S} - {times[-1]:%H:%M:%S} UTC")

    # 5. The database can be searched with SQL (indexes: url, domain, ...).
    print("\n=== SQLite queries ===")
    rows = await db.query("SELECT domain, COUNT(*) AS pages FROM pages GROUP BY domain")
    for row in rows:
        print(f"  {row['domain']}: {row['pages']} pages")
    print("Longest pages:")
    rows = await db.query(
        "SELECT url, LENGTH(text) AS chars FROM pages ORDER BY chars DESC LIMIT 3"
    )
    for row in rows:
        print(f"  {row['chars']:>6} chars  {row['url']}")
    print("Titles with 'love' in the url:")
    rows = await db.query(
        "SELECT url, title FROM pages WHERE url LIKE ? LIMIT 3", ("%love%",)
    )
    for row in rows:
        print(f"  {row['url']}: {row['title']}")


if __name__ == "__main__":
    asyncio.run(demo_day6())
