import asyncio
import itertools
import json
import logging
import re
import time
from collections import Counter
from pathlib import Path

import aiofiles
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urldefrag, urljoin, urlparse
from utils import (
    CrawlerQueue,
    RateLimiter,
    RequestMonitor,
    RobotsParser,
    SemaphoreManager,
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

    # Errors worth retrying: the server is overloaded or the network failed.
    # Other HTTP errors (404, 403, ...) will not change on a retry.
    RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})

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
        max_retries: int = 3,
        backoff_base: float = 1.0,
        backoff_max: float = 30.0,
    ):
        """
        requests_per_second, min_delay, jitter: delays between requests to
        one domain (see RateLimiter); by default there are none.
        respect_robots: check robots.txt before each page and honour its
        Crawl-delay.
        user_agent: User-Agent header of all requests.
        rotate_user_agents: take the User-Agent of each page in turns from
        user_agents (DEFAULT_USER_AGENTS if not given) instead.
        max_retries, backoff_base, backoff_max: on a temporary error
        (RETRY_STATUSES, timeout, connection error) the page is retried up
        to max_retries times after backoff_base * 2**attempt seconds
        (at most backoff_max; a longer Retry-After header wins).
        """
        if max_retries < 0 or backoff_base < 0 or backoff_max < 0:
            raise ValueError("retry settings must not be negative")
        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self._session = None
        self._sites = None
        self.parser = HTMLParser()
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
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.monitor = RequestMonitor()
        self._retries = 0

        # Crawl state, reset by every crawl() call
        self.visited_urls: set[str] = set()
        self.processed_urls: dict[str, dict] = {}
        self.failed_urls: dict[str, str] = {}
        self.blocked_urls: dict[str, str] = {}  # url -> blocked User-Agent

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._timeout = aiohttp.ClientTimeout(
                total=30,
                connect=5,
                sock_connect=None,
                sock_read=10,
                ceil_threshold=5,
            )
            self._connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                limit_per_host=0,
            )
            self._session = aiohttp.ClientSession(
                connector=self._connector,
                timeout=self._timeout,
                headers={"User-Agent": self.user_agent},
            )
        return self._session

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
        self.monitor = RequestMonitor()
        self._retries = 0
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
            "retries": self._retries,
            # requests, current_rps, avg_rps, avg_interval, min_interval,
            # avg_wait (see RequestMonitor)
            **self.monitor.get_stats(),
        }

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
                error = self._describe_error(e)
                logger.warning("Failed %s: %s", url, error)
                self.failed_urls[url] = error
                queue.mark_failed(url, error)
            else:
                logger.info("Done %s (depth %d)", url, depth)
                self.processed_urls[url] = page
                queue.mark_processed(url)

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

    async def _process_page(
        self, url: str, depth: int, user_agent: str | None = None
    ) -> dict:
        user_agent = user_agent or self.user_agent
        crawl_delay = 0.0
        if self.robots is not None:
            crawl_delay = self.robots.get_crawl_delay(user_agent, url)
        html = await self._fetch_with_retries(url, depth, user_agent, crawl_delay)
        page = await self.parser.parse_html(html, url)
        page["depth"] = depth

        # Links must be queued before the page is marked done,
        # otherwise join() could return while new work is being added.
        if depth < self._crawl_max_depth:
            for link in page["links"]:
                self._enqueue(link, depth + 1)
        return page

    async def _fetch_with_retries(
        self, url: str, depth: int, user_agent: str, crawl_delay: float
    ) -> str:
        domain = urlparse(url).netloc
        for attempt in range(self.max_retries + 1):
            # Wait for the domain's turn before taking a semaphore slot,
            # so a sleeping request does not block other domains.
            waited = await self.rate_limiter.acquire(domain, delay=crawl_delay)
            self.monitor.record_wait(waited)
            try:
                async with self.semaphores.acquire(url):
                    logger.info("Downloading %s (depth %d)", url, depth)
                    self.monitor.record_request(domain)
                    return await self.fetch_url(url, user_agent)
            except Exception as e:
                if attempt == self.max_retries or not self._is_retryable(e):
                    raise
                delay = self._backoff_delay(attempt, e)
                self._retries += 1
                logger.warning(
                    "Retry %d/%d for %s in %.1f s: %s",
                    attempt + 1,
                    self.max_retries,
                    url,
                    delay,
                    self._describe_error(e),
                )
                await asyncio.sleep(delay)

    def _is_retryable(self, error: Exception) -> bool:
        if isinstance(error, aiohttp.ClientResponseError):
            return error.status in self.RETRY_STATUSES
        if isinstance(error, aiohttp.ClientConnectorDNSError):
            return False  # the domain does not exist; retrying will not help
        return isinstance(error, (TimeoutError, aiohttp.ClientConnectionError))

    def _backoff_delay(self, attempt: int, error: Exception) -> float:
        """Exponential backoff: base, 2*base, 4*base, ... up to backoff_max."""
        delay = min(self.backoff_max, self.backoff_base * 2**attempt)
        # 429/503 may say how long to wait in seconds: Retry-After: 10
        headers = getattr(error, "headers", None) or {}
        retry_after = headers.get("Retry-After", "")
        if retry_after.isdigit():
            delay = max(delay, min(float(retry_after), self.backoff_max))
        return delay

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

    @staticmethod
    def _describe_error(error: Exception) -> str:
        if isinstance(error, aiohttp.ClientResponseError):
            return f"HTTP {error.status}"
        message = str(error)
        name = type(error).__name__
        return f"{name}: {message}" if message else name

    async def _worker(self):
        while True:
            try:
                url = await self._queue.get()
            except asyncio.QueueShutDown:
                break

            try:
                logger.info("Downloading %s", url)
                site = await self.fetch_url(url)
                self._sites[url] = site
            except aiohttp.ClientResponseError as e:
                logger.warning("HTTP %d for %s: %s", e.status, url, e.message)
            except asyncio.TimeoutError as e:
                logger.warning("%s raised %s", url, type(e).__name__)
            except aiohttp.ClientError as e:
                logger.warning("%s raised %s", url, type(e).__name__)
            except Exception:
                logger.exception("Unexpected error for %s", url)
            else:
                logger.info("Done %s", url)
            finally:
                self._queue.task_done()

    async def fetch_url(self, url: str, user_agent: str | None = None) -> str:
        """Download a page; user_agent overrides the session's User-Agent."""
        headers = {"User-Agent": user_agent} if user_agent else None
        async with self._get_session().get(url, headers=headers) as resp:
            resp.raise_for_status()
            site = await resp.text()
        return site

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        self._sites = {}
        self._queue = asyncio.Queue()
        async with asyncio.TaskGroup() as tg:
            for url in urls:
                await self._queue.put(url)

            for _ in range(self.max_concurrent):
                tg.create_task(self._worker())

            await self._queue.join()
            self._queue.shutdown()

        return self._sites

    async def close(self):
        if self._session:
            await self._session.close()

    async def fetch_and_parse(self, url: str) -> dict:
        html = await self.fetch_url(url)
        return await self.parser.parse_html(html, url)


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


DEMO_URLS = [
    "https://example.com",
    "https://www.python.org",
    "https://httpbin.org/html",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/status/404",
    "https://httpbin.org/status/500",
    "https://this-domain-does-not-exist.invalid",
    "http://10.255.255.1",
]


async def run_crawl(
    urls: list[str], max_concurrent: int
) -> tuple[dict[str, str], float]:
    crawler = AsyncCrawler(max_concurrent=max_concurrent)
    start = time.perf_counter()
    try:
        results = await crawler.fetch_urls(urls)
    finally:
        await crawler.close()
    return results, time.perf_counter() - start


def print_report(
    title: str, urls: list[str], results: dict[str, str], elapsed: float
) -> None:
    print(f"\n=== {title} ===")
    for url in urls:
        if url in results:
            print(f"  OK      {url} ({len(results[url])} chars)")
        else:
            print(f"  FAILED  {url}")
    print(f"Loaded {len(results)}/{len(urls)} pages in {elapsed:.2f} s")


async def fetch_demo():
    """Day 1 demo: parallel vs sequential download."""
    par_results, par_time = await run_crawl(DEMO_URLS, max_concurrent=5)
    seq_results, seq_time = await run_crawl(DEMO_URLS, max_concurrent=1)

    print_report("Parallel (5 workers)", DEMO_URLS, par_results, par_time)
    print_report("Sequential (1 worker)", DEMO_URLS, seq_results, seq_time)
    print(
        f"\nParallel: {par_time:.2f} s, sequential: {seq_time:.2f} s, "
        f"speedup x{seq_time / par_time:.1f}"
    )


PARSE_DEMO_URLS = [
    "https://example.com",
    "https://www.python.org",
    "https://docs.python.org/3/",
    "https://quotes.toscrape.com/",
    "https://httpbin.org/html",
    "https://httpbin.org/status/404",
]

PREVIEW_LIMIT = 5


def preview(items: list, limit: int = PREVIEW_LIMIT) -> list:
    """First `limit` items, with "..." appended if there are more."""
    if len(items) > limit:
        return items[:limit] + ["..."]
    return items


def summarize_page(page: dict) -> dict:
    return {
        "url": page["url"],
        "title": page["title"],
        "text_length": len(page["text"]),
        "links_count": len(page["links"]),
        "links": preview(page["links"]),
        "images_count": len(page["images"]),
        "headings": {
            level: preview(page["headings"].get(level, []))
            for level in ("h1", "h2", "h3")
        },
    }


async def parse_pages(urls: list[str]) -> tuple[list[dict], list[str]]:
    """Fetch and parse pages in parallel; return (parsed pages, failed URLs)."""
    crawler = AsyncCrawler(max_concurrent=5)
    try:
        results = await asyncio.gather(
            *(crawler.fetch_and_parse(url) for url in urls),
            return_exceptions=True,
        )
    finally:
        await crawler.close()

    pages, failed = [], []
    for url, result in zip(urls, results):
        if isinstance(result, aiohttp.ClientResponseError):
            logger.warning("Failed %s: HTTP %d", url, result.status)
            failed.append(url)
        elif isinstance(result, Exception):
            logger.warning("Failed %s: %s", url, type(result).__name__)
            failed.append(url)
        else:
            pages.append(result)
    return pages, failed


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    start = time.perf_counter()
    pages, failed = await parse_pages(PARSE_DEMO_URLS)
    elapsed = time.perf_counter() - start

    for page in pages:
        print(json.dumps(summarize_page(page), ensure_ascii=False, indent=4))

    total_links = sum(len(page["links"]) for page in pages)
    total_text = sum(len(page["text"]) for page in pages)
    total_images = sum(len(page["images"]) for page in pages)
    print("\n=== Statistics ===")
    print(f"Parsed:      {len(pages)}/{len(PARSE_DEMO_URLS)} pages")
    for url in failed:
        print(f"Failed:      {url}")
    print(f"Links:       {total_links}")
    print(f"Images:      {total_images}")
    print(f"Text length: {total_text} chars")
    if pages:
        print(f"Avg text:    {total_text // len(pages)} chars per page")
    print(f"Time:        {elapsed:.2f} s")


CRAWL_DEMO_START_URLS = [
    "https://quotes.toscrape.com/",
    "https://books.toscrape.com/",
]
RESULTS_DIR = Path(__file__).resolve().parents[2] / "data"


async def save_results(path: Path, data: dict) -> None:
    """Write data as pretty JSON without blocking the event loop."""
    path.parent.mkdir(parents=True, exist_ok=True)
    async with aiofiles.open(path, "w", encoding="utf-8") as f:
        await f.write(json.dumps(data, ensure_ascii=False, indent=2))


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


if __name__ == "__main__":
    asyncio.run(demo_day4())
