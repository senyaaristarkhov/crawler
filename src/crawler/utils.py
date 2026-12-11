"""Helpers of the crawler: queue, limits, robots.txt, retries, circuit
breaker, sitemaps.

    CrawlerQueue, SemaphoreManager, RateLimiter, RequestMonitor
    RobotsParser
    RetryStrategy, RetryPolicy     automatic retries with backoff
    CircuitBreaker                 pause a domain that keeps failing
    SitemapParser                  pages listed in sitemap.xml
"""

import asyncio
import itertools
import logging
import random
import re
import time
import zlib
from collections import Counter, defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from functools import lru_cache
from urllib.parse import urljoin, urlparse

import aiohttp
from lxml import etree

from models import (
    CrawlerError,
    NetworkError,
    PermanentError,
    RateLimitError,
    ServerError,
    TransientError,
    classify_error,
    describe_error,
)

# ============================================================================
# Queue, limits, robots.txt
# ============================================================================


logger = logging.getLogger(__name__)

# Our bot's name; AsyncCrawler and the settings file default to it.
DEFAULT_USER_AGENT = "AsyncCrawler/1.0"


async def read_limited(resp: aiohttp.ClientResponse, limit: int) -> tuple[bytes, bool]:
    """The body of a response, at most `limit` bytes; True if there was more.

    content.read(n) returns what has arrived so far, not n bytes: the body
    is read in chunks until the end or the limit.
    """
    body = bytearray()
    async for chunk in resp.content.iter_chunked(64 * 1024):
        body += chunk
        if len(body) > limit:
            return bytes(body[:limit]), True
    return bytes(body), False


class CrawlerQueue:
    def __init__(self):
        self._queue = asyncio.PriorityQueue()
        self._counter = itertools.count()
        self._seen: set[str] = set()
        self._in_progress: set[str] = set()
        self._processed: set[str] = set()
        self._failed: dict[str, str] = {}
        self._skipped: dict[str, str] = {}

    def add_url(self, url: str, priority: int = 0) -> bool:
        if url in self._seen:
            return False
        try:
            self._queue.put_nowait((-priority, next(self._counter), url))
        except asyncio.QueueShutDown:
            return False
        self._seen.add(url)
        return True

    async def get_next(self) -> str | None:
        try:
            _, _, url = await self._queue.get()
        except asyncio.QueueShutDown:
            return None
        self._in_progress.add(url)
        return url

    def mark_processed(self, url: str):
        self._finish(url)
        self._processed.add(url)

    def mark_failed(self, url: str, error: str):
        self._finish(url)
        self._failed[url] = error

    def mark_skipped(self, url: str, reason: str):
        """Done without downloading, e.g. blocked by robots.txt."""
        self._finish(url)
        self._skipped[url] = reason

    def get_stats(self) -> dict:
        return {
            "queued": self._queue.qsize(),
            "in_progress": len(self._in_progress),
            "processed": len(self._processed),
            "failed": len(self._failed),
            "skipped": len(self._skipped),
            "seen": len(self._seen),
        }

    async def join(self):
        await self._queue.join()

    def shutdown(self, immediate: bool = False):
        """Close the queue; waiting get_next() calls return None.

        With immediate=True the URLs still waiting in the queue are dropped.
        """
        self._queue.shutdown(immediate=immediate)

    def _finish(self, url: str):
        if url not in self._in_progress:
            raise ValueError(f"{url} was not taken from the queue")
        self._in_progress.remove(url)
        self._queue.task_done()


class SemaphoreManager:
    """Limits concurrent requests globally and per domain.

    Usage:
        async with semaphores.acquire(url):
            ...  # at most max_concurrent requests in total
                 # and max_per_domain requests to url's domain
    """

    def __init__(self, max_concurrent: int, max_per_domain: int = 2):
        if max_concurrent < 1 or max_per_domain < 1:
            raise ValueError("limits must be at least 1")
        self.max_concurrent = max_concurrent
        self.max_per_domain = max_per_domain
        self._global = asyncio.Semaphore(max_concurrent)
        self._domain_semaphores: defaultdict[str, asyncio.Semaphore] = defaultdict(
            lambda: asyncio.Semaphore(self.max_per_domain)
        )
        self._active = 0
        self._active_by_domain: Counter[str] = Counter()

    @asynccontextmanager
    async def acquire(self, url: str):
        domain = urlparse(url).netloc
        # Domain first: tasks waiting for a busy domain must not hold
        # global slots that requests to other domains could use.
        async with self._domain_semaphores[domain]:
            async with self._global:
                self._active += 1
                self._active_by_domain[domain] += 1
                try:
                    yield
                finally:
                    self._active -= 1
                    self._active_by_domain[domain] -= 1
                    if not self._active_by_domain[domain]:
                        del self._active_by_domain[domain]

    def get_stats(self) -> dict:
        return {
            "active": self._active,
            "active_by_domain": dict(self._active_by_domain),
            "max_concurrent": self.max_concurrent,
            "max_per_domain": self.max_per_domain,
        }


class RateLimiter:
    """Spaces out requests, per domain (default) or globally.

    The gap between two requests is
        max(1 / requests_per_second, min_delay, delay) + random(0, jitter)
    where delay is given to acquire() (e.g. Crawl-delay from robots.txt).
    requests_per_second=None means no limit by rate alone.

    Usage:
        await rate_limiter.acquire(domain)
        ...  # make the request
    """

    def __init__(
        self,
        requests_per_second: float | None = 1.0,
        per_domain: bool = True,
        jitter: float = 0.0,
        min_delay: float = 0.0,
    ):
        if requests_per_second is not None and requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive or None")
        if jitter < 0 or min_delay < 0:
            raise ValueError("jitter and min_delay must not be negative")
        self.requests_per_second = requests_per_second
        self.per_domain = per_domain
        self.jitter = jitter
        self.min_delay = min_delay
        self._global_timestamp: float = 0.0
        self._domain_timestamps: defaultdict[str, float] = defaultdict(float)

    async def acquire(self, domain: str = None, delay: float = 0.0) -> float:
        """Wait for the next free slot; return how long we waited."""
        if self.per_domain and domain is None:
            raise ValueError("domain must be provided when per_domain is True")

        if self.per_domain:
            timestamp = self._domain_timestamps[domain]
        else:
            timestamp = self._global_timestamp
        now = time.monotonic()
        open_slot = max(now, timestamp + self._interval(delay))
        wait_time = open_slot - now
        if self.per_domain:
            self._domain_timestamps[domain] = open_slot
        else:
            self._global_timestamp = open_slot
        await asyncio.sleep(wait_time)
        return wait_time

    def pause(self, domain: str = None, seconds: float = 0.0):
        """Hold back the next requests for at least `seconds`.

        Used after HTTP 429: the whole domain slows down, not only the
        request that got the error. Requests that already reserved an
        earlier slot are not affected.
        """
        until = time.monotonic() + seconds
        if self.per_domain:
            if domain is None:
                raise ValueError("domain must be provided when per_domain is True")
            self._domain_timestamps[domain] = max(
                self._domain_timestamps[domain], until
            )
        else:
            self._global_timestamp = max(self._global_timestamp, until)

    def _interval(self, delay: float) -> float:
        rate_gap = 0.0
        if self.requests_per_second is not None:
            rate_gap = 1.0 / self.requests_per_second
        gap = max(rate_gap, self.min_delay, delay)
        return gap + random.uniform(0, self.jitter)


class RequestMonitor:
    """Collects request rate and delay statistics.

    Call record_request(domain) right before each HTTP request and
    record_wait(seconds) with the time spent in the rate limiter.
    """

    def __init__(self, window: float = 5.0):
        self.window = window  # seconds for the "current" req/sec
        self.started_at = time.monotonic()
        self.requests = 0
        self._recent: deque[float] = deque()
        self._last_by_domain: dict[str, float] = {}
        self._interval_total = 0.0
        self._interval_count = 0
        self._interval_min: float | None = None
        self._wait_total = 0.0
        self._wait_count = 0

    def record_wait(self, seconds: float):
        self._wait_total += seconds
        self._wait_count += 1

    def record_request(self, domain: str):
        now = time.monotonic()
        self.requests += 1
        self._recent.append(now)
        last = self._last_by_domain.get(domain)
        if last is not None:
            # Interval between two requests to the same domain.
            interval = now - last
            self._interval_total += interval
            self._interval_count += 1
            if self._interval_min is None or interval < self._interval_min:
                self._interval_min = interval
        self._last_by_domain[domain] = now

    def current_rps(self) -> float:
        """Requests per second over the last `window` seconds."""
        now = time.monotonic()
        while self._recent and self._recent[0] < now - self.window:
            self._recent.popleft()
        span = min(self.window, now - self.started_at)
        return len(self._recent) / span if span > 0 else 0.0

    def get_stats(self) -> dict:
        elapsed = time.monotonic() - self.started_at
        return {
            "requests": self.requests,
            "current_rps": self.current_rps(),
            "avg_rps": self.requests / elapsed if elapsed > 0 else 0.0,
            # None until a domain got at least two requests
            "avg_interval": (
                self._interval_total / self._interval_count
                if self._interval_count
                else None
            ),
            "min_interval": self._interval_min,
            "avg_wait": (
                self._wait_total / self._wait_count if self._wait_count else 0.0
            ),
        }


class RobotsParser:
    """Downloads robots.txt and checks URLs against it (RFC 9309).

    Rules are cached per origin (scheme://host:port): robots.txt of an
    origin is downloaded only once, even if many workers ask at the same
    time.

    Pass a shared aiohttp session (in __init__ or later via .session) to
    reuse its connections; without it a temporary session is opened for
    each robots.txt download.

    Usage:
        robots = RobotsParser(user_agent="MyBot/1.0", session=session)
        await robots.fetch_robots("https://example.com/")
        robots.can_fetch("https://example.com/page", "MyBot/1.0")
        robots.get_crawl_delay("MyBot/1.0")
        robots.get_sitemaps("https://example.com/")  # its Sitemap: lines
    """

    MAX_SIZE = 500 * 1024  # RFC 9309: parse at least 500 KiB

    def __init__(
        self,
        user_agent: str = "*",
        session: aiohttp.ClientSession | None = None,
        timeout: float = 10.0,
        fetcher=None,
    ):
        # fetcher: async (url) -> (status, text); replaces HTTP in tests
        self.user_agent = user_agent
        self.session = session  # not closed here: its owner closes it
        self.timeout = timeout
        self._fetcher = fetcher or self._http_fetch
        self._cache: dict[str, dict] = {}
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def fetch_robots(self, base_url: str) -> dict:
        """Loads (or takes from cache) robots.txt of base_url's site."""
        origin = self._origin(base_url)
        if origin not in self._cache:
            async with self._locks[origin]:
                # Another worker may have loaded it while we were waiting.
                if origin not in self._cache:
                    self._cache[origin] = await self._load(origin)
        return self._cache[origin]

    def can_fetch(self, url: str, user_agent: str = "*") -> bool:
        """Checks url against cached rules; call fetch_robots first."""
        robots = self._cached(url)
        if robots["mode"] != "parsed":
            return robots["mode"] == "allow_all"

        parts = urlparse(url)
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        if path == "/robots.txt":
            return True

        # The longest matching rule wins; on a tie Allow wins.
        best_length, allowed = -1, True
        for group in self._select_groups(robots["groups"], user_agent):
            for rule in group["rules"]:
                if not self._pattern(rule["path"]).match(path):
                    continue
                length = len(rule["path"])
                if length > best_length or (length == best_length and rule["allow"]):
                    best_length, allowed = length, rule["allow"]
        return allowed

    def get_crawl_delay(self, user_agent: str = "*", url: str = None) -> float:
        """Crawl-delay in seconds for user_agent, 0.0 if not set.

        url chooses the site; it may be omitted if only one site is cached.
        """
        if url is not None:
            robots = self._cached(url)
        elif len(self._cache) == 1:
            robots = next(iter(self._cache.values()))
        else:
            raise ValueError("url is required unless exactly one robots.txt is cached")
        delays = [
            group["crawl_delay"]
            for group in self._select_groups(robots["groups"], user_agent)
            if group["crawl_delay"] is not None
        ]
        return max(delays, default=0.0)

    def get_sitemaps(self, url: str) -> list[str]:
        """Sitemap URLs listed in the site's robots.txt (may be empty)."""
        return list(self._cached(url)["sitemaps"])

    async def _load(self, origin: str) -> dict:
        robots_url = origin + "/robots.txt"
        try:
            status, text = await self._fetcher(robots_url)
        except (aiohttp.ClientError, TimeoutError, OSError) as e:
            logger.warning(
                "Cannot load %s (%s): disallow all",
                robots_url,
                type(e).__name__,
            )
            return self._result(robots_url, None, "disallow_all")

        if 200 <= status < 300:
            groups = self._parse(text)
            sitemaps = self._parse_sitemaps(text, robots_url)
            return self._result(robots_url, status, "parsed", groups, sitemaps)
        if status == 429 or status >= 500:
            # Server is unavailable: rules unknown, be careful.
            logger.warning("%s returned HTTP %d: disallow all", robots_url, status)
            return self._result(robots_url, status, "disallow_all")
        # 4xx (usually 404): no robots.txt, everything is allowed.
        return self._result(robots_url, status, "allow_all")

    async def _http_fetch(self, url: str) -> tuple[int, str]:
        headers = {}
        if self.user_agent != "*":
            headers["User-Agent"] = self.user_agent
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        if self.session is not None:
            return await self._get(self.session, url, headers, timeout)
        async with aiohttp.ClientSession() as session:
            return await self._get(session, url, headers, timeout)

    async def _get(self, session, url, headers, timeout) -> tuple[int, str]:
        # headers and timeout of a single request override the session's
        async with session.get(url, headers=headers, timeout=timeout) as resp:
            body, _ = await read_limited(resp, self.MAX_SIZE)  # the rest is ignored
            return resp.status, body.decode("utf-8", errors="replace")

    @staticmethod
    def _result(robots_url, status, mode, groups=(), sitemaps=()) -> dict:
        return {
            "robots_url": robots_url,
            "status": status,
            "mode": mode,  # "parsed", "allow_all" or "disallow_all"
            "groups": list(groups),
            "sitemaps": list(sitemaps),
        }

    @staticmethod
    def _parse_sitemaps(text: str, robots_url: str) -> list[str]:
        """Sitemap: lines. They do not belong to any User-agent group."""
        sitemaps = []
        for raw_line in text.splitlines():
            key, _, value = raw_line.split("#", 1)[0].partition(":")
            value = value.strip()
            if key.strip().lower() == "sitemap" and value:
                url = urljoin(robots_url, value)
                if url not in sitemaps:
                    sitemaps.append(url)
        return sitemaps

    @classmethod
    def _parse(cls, text: str) -> list[dict]:
        groups: list[dict] = []
        group = None
        previous_was_agent = False

        for raw_line in text.splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            key, value = key.strip().lower(), value.strip()

            if key == "user-agent":
                # Several User-agent lines in a row share one group.
                if not previous_was_agent:
                    group = {"user_agents": [], "rules": [], "crawl_delay": None}
                    groups.append(group)
                group["user_agents"].append(cls._product_token(value))
                previous_was_agent = True
                continue
            previous_was_agent = False

            if group is None:
                continue  # rules before any User-agent are ignored
            elif key in ("allow", "disallow"):
                if value:  # empty Disallow means "allow everything"
                    group["rules"].append({"allow": key == "allow", "path": value})
            elif key == "crawl-delay":
                try:
                    delay = float(value)
                except ValueError:
                    continue
                if delay >= 0:
                    group["crawl_delay"] = delay
        return groups

    @classmethod
    def _select_groups(cls, groups: list[dict], user_agent: str) -> list:
        """Groups for user_agent, or the "*" groups if there are none."""
        token = cls._product_token(user_agent)
        selected = [group for group in groups if token in group["user_agents"]]
        if not selected:
            selected = [group for group in groups if "*" in group["user_agents"]]
        return selected

    @staticmethod
    def _product_token(user_agent: str) -> str:
        # "MyBot/1.0 (+https://...)" -> "mybot"
        return user_agent.strip().split("/")[0].split()[0].lower() or "*"

    @staticmethod
    @lru_cache(maxsize=1024)
    def _pattern(path: str) -> re.Pattern:
        # "*" matches any characters, a trailing "$" anchors the end.
        anchored = path.endswith("$")
        if anchored:
            path = path[:-1]
        regex = ".*".join(re.escape(part) for part in path.split("*"))
        return re.compile(regex + ("$" if anchored else ""))

    def _cached(self, url: str) -> dict:
        origin = self._origin(url)
        if origin not in self._cache:
            raise LookupError(
                f"robots.txt for {origin} is not loaded, call fetch_robots first"
            )
        return self._cache[origin]

    @staticmethod
    def _origin(url: str) -> str:
        parts = urlparse(url)
        if not parts.scheme or not parts.netloc:
            raise ValueError(f"absolute URL expected: {url!r}")
        return f"{parts.scheme.lower()}://{parts.netloc.lower()}"


# ============================================================================
# Retries
#
# Automatic retries with exponential backoff.
# ============================================================================


@dataclass(frozen=True)
class RetryPolicy:
    """Retry settings for one error type.

    A field left as None is taken from the RetryStrategy itself.
    """

    max_retries: int | None = None
    base_delay: float | None = None
    backoff_factor: float | None = None

    def __post_init__(self):
        _check_settings(self.max_retries, self.base_delay, self.backoff_factor)


@dataclass
class RetryStats:
    """What happened in execute_with_retry() calls."""

    calls: int = 0
    succeeded: int = 0
    failed: int = 0
    # calls that failed at first but succeeded after one or more retries
    succeeded_after_retry: int = 0
    # every failed attempt, by error type: {"TransientError": 5, ...}
    errors_by_type: Counter = field(default_factory=Counter)
    retries: int = 0
    # time of a retry = pause before it + the retried attempt itself
    retry_time_total: float = 0.0
    # url -> "HTTP 404": calls that ended with a PermanentError
    permanent_errors: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "calls": self.calls,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "succeeded_after_retry": self.succeeded_after_retry,
            "errors_by_type": dict(self.errors_by_type),
            "retries": self.retries,
            "avg_retry_time": (
                self.retry_time_total / self.retries if self.retries else None
            ),
            "permanent_errors": dict(self.permanent_errors),
        }


def _check_settings(max_retries=None, base_delay=None, backoff_factor=None):
    if max_retries is not None and max_retries < 0:
        raise ValueError("max_retries must not be negative")
    if base_delay is not None and base_delay < 0:
        raise ValueError("base_delay must not be negative")
    if backoff_factor is not None and backoff_factor < 1:
        raise ValueError("backoff_factor must be at least 1")


def _first_set(value, default):
    return default if value is None else value


def _check_error_type(error_type, where: str):
    # Errors are classified before any check, so raw types such as
    # TimeoutError would never match: only our own classes make sense.
    if not (isinstance(error_type, type) and issubclass(error_type, CrawlerError)):
        raise TypeError(
            f"{where} must contain CrawlerError subclasses, got {error_type!r}"
        )


class RetryStrategy:
    """Calls an async function again when it fails with a retryable error.

    Every error is first classified with classify_error(). It is retried if
    it is an instance of one of retry_on and its type has retries left.
    Retries are counted per error type: with the default policies a page
    may get up to 3 retries after timeouts/503, but only 1 after HTTP 500.

    Before retry number n (0, 1, 2, ...) of an error type the strategy waits

        min(max_delay, base_delay * backoff_factor ** n)

    seconds, with max_retries, base_delay and backoff_factor taken from the
    policy of that type. If the server sent a longer Retry-After, that is
    used instead (also at most max_delay).

    Usage:
        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            policies={ServerError: RetryPolicy(max_retries=1)},
        )
        html = await strategy.execute_with_retry(crawler.fetch_url, url)
    """

    DEFAULT_RETRY_ON = (TransientError, NetworkError)

    # Pass policies={} to use the same settings for every error type.
    DEFAULT_POLICIES = {
        # 429: we are too fast, so start with a longer pause: 5, 10, 20 s
        RateLimitError: RetryPolicy(base_delay=5.0),
        # 500 is often a bug on the server: a retry rarely helps
        ServerError: RetryPolicy(max_retries=1),
        # refused / DNS: if two retries did not help, the host is down
        NetworkError: RetryPolicy(max_retries=2),
    }

    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_on: list[type[CrawlerError]] | None = None,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
        policies: dict[type[CrawlerError], RetryPolicy] | None = None,
    ):
        _check_settings(max_retries, base_delay, backoff_factor)
        if max_delay < 0:
            raise ValueError("max_delay must not be negative")
        if retry_on is None:
            retry_on = self.DEFAULT_RETRY_ON
        if policies is None:
            policies = self.DEFAULT_POLICIES
        for error_type in retry_on:
            _check_error_type(error_type, "retry_on")
        for error_type in policies:
            _check_error_type(error_type, "policies")

        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.retry_on = tuple(retry_on)
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.policies = dict(policies)
        self.stats = RetryStats()

    def reset_stats(self):
        self.stats = RetryStats()

    async def execute_with_retry(self, coro, *args, **kwargs):
        """Await coro(*args, **kwargs), retrying it on retryable errors.

        coro is an async function, not a coroutine object: a coroutine can
        be awaited only once, so the function is called again for every
        attempt. The first str argument (or url=...) is used as the URL in
        logs and errors.

        Every failed attempt is logged with the error type, URL, attempt
        number and the pause before the next one; every call ends with a
        "Result for <url>: success/failure ..." line. Counts go to
        self.stats (RetryStats).

        Returns the result of the first successful attempt. Raises the
        classified error (a CrawlerError, with the original exception as
        __cause__) when the error is not retryable or its retries ran out. Errors that
        classify_error() does not know are raised unchanged.
        """
        if asyncio.iscoroutine(coro):
            raise TypeError("pass the async function itself: f, not f()")
        url = self._find_url(args, kwargs)
        stats = self.stats
        stats.calls += 1
        started = time.monotonic()
        last_error_at = None  # to time each retry

        retries: Counter[type] = Counter()  # retries made, per error type
        while True:
            attempt = retries.total() + 1
            try:
                result = await coro(*args, **kwargs)
            except Exception as e:
                now = time.monotonic()
                self._time_retry(last_error_at, now)
                error = classify_error(e, url)
                if error is None:
                    # Not a download error, most likely a bug: no retries.
                    # Counted, but logging it is up to the caller.
                    stats.failed += 1
                    stats.errors_by_type[type(e).__name__] += 1
                    raise
                error_type = type(error)
                stats.errors_by_type[error_type.__name__] += 1
                done = retries[error_type]
                if not self.should_retry(error, done):
                    self._record_failure(error, url, attempt, now - started)
                    if error is e:
                        raise
                    raise error from e

                delay = self.get_delay(error, done)
                logger.warning(
                    "%s on %s (attempt %d): %s -> retry %d/%d in %.1f s",
                    error_type.__name__,
                    url,
                    attempt,
                    error,
                    done + 1,
                    self.max_retries_for(error),
                    delay,
                )
                await asyncio.sleep(delay)
                retries[error_type] += 1
                last_error_at = now
            else:
                now = time.monotonic()
                self._time_retry(last_error_at, now)
                stats.succeeded += 1
                if attempt > 1:
                    stats.succeeded_after_retry += 1
                    logger.info(
                        "Result for %s: success after %d retr%s (%.1f s)",
                        url,
                        attempt - 1,
                        "y" if attempt == 2 else "ies",
                        now - started,
                    )
                else:
                    logger.debug("Result for %s: success", url)
                return result

    def _time_retry(self, last_error_at: float | None, now: float):
        if last_error_at is not None:  # this attempt was a retry
            self.stats.retries += 1
            self.stats.retry_time_total += now - last_error_at

    def _record_failure(
        self, error: CrawlerError, url: str | None, attempts: int, elapsed: float
    ):
        retryable = isinstance(error, self.retry_on)
        self.stats.failed += 1
        if isinstance(error, PermanentError):
            self.stats.permanent_errors[url] = str(error)
        logger.warning(
            "Result for %s: failure, %s (%s), %s (%d attempt%s, %.1f s)",
            url,
            type(error).__name__,
            error,
            "retries exhausted" if retryable else "not retryable",
            attempts,
            "" if attempts == 1 else "s",
            elapsed,
        )

    def should_retry(self, error: CrawlerError, retries_done: int) -> bool:
        """retries_done: retries already made after errors of this type."""
        if not isinstance(error, self.retry_on):
            return False
        return retries_done < self.max_retries_for(error)

    def get_delay(self, error: CrawlerError, retries_done: int) -> float:
        """Pause before the next retry of this error type."""
        policy = self.policy_for(error)
        delay = policy.base_delay * policy.backoff_factor**retries_done
        delay = min(self.max_delay, delay)
        if error.retry_after is not None:
            delay = max(delay, min(error.retry_after, self.max_delay))
        return delay

    def max_retries_for(self, error: CrawlerError) -> int:
        return self.policy_for(error).max_retries

    def policy_for(self, error: CrawlerError) -> RetryPolicy:
        """Settings for an error, with no None fields.

        Taken from the policy of the nearest error type in the inheritance
        chain (ServerError -> TransientError -> CrawlerError); the fields it
        leaves as None come from the strategy itself.
        """
        policy = next(
            (self.policies[cls] for cls in type(error).__mro__ if cls in self.policies),
            RetryPolicy(),
        )
        return RetryPolicy(
            max_retries=_first_set(policy.max_retries, self.max_retries),
            base_delay=_first_set(policy.base_delay, self.base_delay),
            backoff_factor=_first_set(policy.backoff_factor, self.backoff_factor),
        )

    @staticmethod
    def _find_url(args: tuple, kwargs: dict) -> str | None:
        if isinstance(kwargs.get("url"), str):
            return kwargs["url"]
        return next((arg for arg in args if isinstance(arg, str)), None)


# ============================================================================
# Circuit breaker
#
# Circuit breaker: stop sending requests to a domain that keeps failing.
# ============================================================================


CLOSED = "closed"  # normal work
OPEN = "open"  # the domain is blocked for recovery_time seconds
HALF_OPEN = "half_open"  # one trial request decides: close or open again


@dataclass
class _Circuit:
    """State of one domain."""

    window: int
    state: str = CLOSED
    results: deque = field(init=False)  # True = failed, False = succeeded
    open_until: float = 0.0
    trial_running: bool = False
    times_opened: int = 0
    # Set (and replaced by a new one) when the trial request finishes.
    trial_done: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self):
        self.results = deque(maxlen=self.window)


class CircuitBreaker:
    """Blocks a domain for a while when too many of its requests fail.

    For every domain it remembers the results of the last `window`
    requests. A request failed if it ended with a server or network
    problem (TransientError, NetworkError: 503, 500, 429, timeouts,
    refused connections). Answers like 404 count as successes: the server
    is alive, the page just does not exist.

        closed ──(failure_rate of the last `window` failed)──> open
        open ──(recovery_time passed)──> half_open
        half_open ──(trial request succeeded)──> closed
        half_open ──(trial request failed)──> open

    The rate is checked once a domain has at least min_requests results.
    While a domain is open or its trial request runs, other requests to
    it wait.

    Usage:
        async with breaker.request(domain):
            await download()
    """

    FAILURES = (TransientError, NetworkError)

    def __init__(
        self,
        failure_rate: float = 0.5,
        window: int = 10,
        min_requests: int = 5,
        recovery_time: float = 30.0,
    ):
        if not 0 < failure_rate <= 1:
            raise ValueError("failure_rate must be in (0, 1]")
        if window < 1 or not 1 <= min_requests <= window:
            raise ValueError("need window >= 1 and 1 <= min_requests <= window")
        if recovery_time < 0:
            raise ValueError("recovery_time must not be negative")
        self.failure_rate = failure_rate
        self.window = window
        self.min_requests = min_requests
        self.recovery_time = recovery_time
        self._circuits: defaultdict[str, _Circuit] = defaultdict(
            lambda: _Circuit(window)
        )

    @asynccontextmanager
    async def request(self, domain: str):
        """Wait until the domain may be requested; record how it ended."""
        trial = await self.before_request(domain)
        try:
            yield
        except BaseException as e:
            self.after_request(domain, e, trial)
            raise
        self.after_request(domain, None, trial)

    async def before_request(self, domain: str) -> bool:
        """Wait until a request may be sent.

        Returns True if this request is the trial of a half-open domain:
        pass it on to after_request().
        """
        circuit = self._circuits[domain]
        while True:
            if circuit.state == CLOSED:
                return False
            if circuit.state == OPEN:
                left = circuit.open_until - time.monotonic()
                if left > 0:
                    await asyncio.sleep(left)
                    continue
                circuit.state = HALF_OPEN
                logger.info("Circuit for %s is half-open: one trial request", domain)
            # HALF_OPEN: the first request is the trial, the rest wait for it.
            if not circuit.trial_running:
                circuit.trial_running = True
                return True
            await circuit.trial_done.wait()

    def after_request(
        self, domain: str, error: BaseException | None = None, trial: bool = False
    ):
        """Record how a request that passed before_request() ended."""
        circuit = self._circuits[domain]
        failed = self._is_failure(error)
        if trial:
            circuit.trial_running = False
            if failed is True:
                self._open(domain, circuit, "the trial request failed")
            elif failed is False:
                circuit.state = CLOSED
                circuit.results.clear()
                logger.info("Circuit for %s is closed: the domain recovered", domain)
            # failed is None: the domain stays half-open, a waiter tries next
            circuit.trial_done.set()
            circuit.trial_done = asyncio.Event()
            return
        # A request sent before the domain was opened may end later:
        # only results of a closed domain count.
        if circuit.state != CLOSED or failed is None:
            return
        circuit.results.append(failed)
        failures = sum(circuit.results)
        if (
            len(circuit.results) >= self.min_requests
            and failures / len(circuit.results) >= self.failure_rate
        ):
            self._open(
                domain,
                circuit,
                f"{failures} of the last {len(circuit.results)} requests failed",
            )

    def get_stats(self) -> dict:
        """{domain: {"state": ..., "times_opened": ...}}"""
        return {
            domain: {"state": circuit.state, "times_opened": circuit.times_opened}
            for domain, circuit in self._circuits.items()
        }

    def _open(self, domain: str, circuit: _Circuit, reason: str):
        circuit.state = OPEN
        circuit.open_until = time.monotonic() + self.recovery_time
        circuit.times_opened += 1
        circuit.results.clear()
        logger.warning(
            "Circuit for %s is open for %.1f s: %s",
            domain,
            self.recovery_time,
            reason,
        )

    def _is_failure(self, error: BaseException | None) -> bool | None:
        """True: server/network trouble; False: the server answered;
        None: tells nothing about the domain (a bug, a cancelled task)."""
        if error is None:
            return False
        classified = classify_error(error)
        if classified is None:
            return None
        return isinstance(classified, self.FAILURES)


# ============================================================================
# Sitemaps
#
# sitemap.xml: a list of a site's pages published by the site itself (day 7).
#
# Two kinds of XML files (https://www.sitemaps.org/protocol.html):
#
#     <urlset>        <url><loc>https://site.com/page</loc></url> ...
#     <sitemapindex>  <sitemap><loc>https://site.com/sitemap-2.xml</loc></sitemap> ...
#
# An index lists other sitemaps; they are loaded recursively. A sitemap may
# be gzip-compressed (sitemap.xml.gz) or a plain text file with one URL per
# line.
# ============================================================================


URLSET = "urlset"
INDEX = "sitemapindex"


class SitemapParser:
    """Downloads sitemaps and returns the page URLs from them.

    Usage:
        sitemaps = SitemapParser(user_agent="MyBot/1.0", session=session)
        urls = await sitemaps.fetch_sitemap("https://site.com/sitemap.xml")

    Limits protect against huge or broken sites: max_urls URLs in total,
    indexes nested at most max_depth levels, a file at most MAX_SIZE
    bytes (the protocol's limit), and each sitemap is loaded once, so an
    index that lists itself does not loop.

    A sitemap that cannot be downloaded or parsed is logged and skipped:
    the URLs from the other sitemaps are still returned.

    retry_strategy (RetryStrategy) retries downloads; fetcher: async
    (url) -> bytes replaces HTTP in tests.
    """

    MAX_SIZE = 50 * 1024 * 1024  # 50 MB uncompressed

    def __init__(
        self,
        user_agent: str | None = None,
        session: aiohttp.ClientSession | None = None,
        timeout: float = 30.0,
        max_urls: int = 50_000,
        max_depth: int = 3,
        retry_strategy=None,
        fetcher=None,
    ):
        if max_urls < 1:
            raise ValueError("max_urls must be at least 1")
        if max_depth < 0:
            raise ValueError("max_depth must be non-negative")
        self.user_agent = user_agent
        self.session = session  # not closed here: its owner closes it
        self.timeout = timeout
        self.max_urls = max_urls
        self.max_depth = max_depth
        self.retry_strategy = retry_strategy
        self._fetcher = fetcher or self._http_fetch
        self.loaded = 0  # sitemap files read
        self.failed = 0  # sitemap files that could not be downloaded or parsed

    def get_stats(self) -> dict:
        return {"loaded": self.loaded, "failed": self.failed}

    def reset_stats(self) -> None:
        self.loaded = self.failed = 0
        if self.retry_strategy is not None:
            self.retry_strategy.reset_stats()

    async def fetch_sitemap(self, sitemap_url: str) -> list[str]:
        """All page URLs from a sitemap or a sitemap index, without duplicates."""
        urls: dict[str, None] = {}  # an ordered set
        await self._collect(sitemap_url, 0, set(), urls)
        return list(urls)

    async def _collect(
        self, sitemap_url: str, depth: int, seen: set[str], urls: dict[str, None]
    ) -> None:
        if sitemap_url in seen or len(urls) >= self.max_urls:
            return
        seen.add(sitemap_url)
        try:
            kind, locations = self.parse(await self._download(sitemap_url))
        except Exception as e:
            self.failed += 1
            # "HTTP 404" rather than aiohttp's long text; RetryStrategy has
            # already classified the error if it was used
            error = classify_error(e, sitemap_url) or e
            logger.warning("Sitemap %s skipped: %s", sitemap_url, describe_error(error))
            return
        self.loaded += 1
        locations = self._absolute(sitemap_url, locations)
        logger.info(
            "Sitemap %s: %d %s",
            sitemap_url,
            len(locations),
            "sitemaps" if kind == INDEX else "URLs",
        )

        if kind == INDEX:
            if depth >= self.max_depth:
                logger.warning(
                    "Sitemap index %s is nested too deep (%d), skipped",
                    sitemap_url,
                    depth,
                )
                return
            # One by one, not at once: an index may list hundreds of files
            # on the same server.
            for child in locations:
                await self._collect(child, depth + 1, seen, urls)
            return

        for url in locations:
            if len(urls) >= self.max_urls:
                logger.warning(
                    "Sitemap limit of %d URLs reached at %s", self.max_urls, sitemap_url
                )
                return
            urls[url] = None

    async def _download(self, url: str) -> bytes:
        if self.retry_strategy is None:
            return await self._fetcher(url)
        return await self.retry_strategy.execute_with_retry(self._fetcher, url)

    @classmethod
    def parse(cls, data: bytes) -> tuple[str, list[str]]:
        """("urlset" or "sitemapindex", the <loc> values) of one file.

        Raises ValueError if the data is not a sitemap (an HTML error page,
        an unknown root element, a file that is too large).
        """
        data = cls._decompress(data).removeprefix(b"\xef\xbb\xbf")  # UTF-8 BOM
        if not data.lstrip().startswith(b"<"):
            # A text sitemap: one URL per line.
            text = data.decode("utf-8", errors="replace")
            return URLSET, [line.strip() for line in text.splitlines() if line.strip()]

        # resolve_entities / no_network: an XML file must not make the parser
        # read local files or expand "billion laughs" entities.
        parser = etree.XMLParser(
            resolve_entities=False, no_network=True, recover=True, huge_tree=False
        )
        root = etree.fromstring(data, parser)
        if root is None:
            raise ValueError("not XML")
        kind = etree.QName(root).localname
        if kind not in (URLSET, INDEX):
            raise ValueError(f"not a sitemap: <{kind}>")
        # "{*}loc": <loc> in any namespace; sites differ in how they write it
        locations = [
            element.text.strip()
            for element in root.iter("{*}loc")
            if element.text and element.text.strip()
        ]
        return kind, locations

    @classmethod
    def _decompress(cls, data: bytes) -> bytes:
        if not data.startswith(b"\x1f\x8b"):  # gzip magic number
            return data
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)  # gzip header
        # max_length: a small .gz file can unpack to gigabytes
        result = decompressor.decompress(data, cls.MAX_SIZE)
        if decompressor.unconsumed_tail:
            raise ValueError(f"sitemap larger than {cls.MAX_SIZE} bytes")
        return result

    @staticmethod
    def _absolute(sitemap_url: str, locations: list[str]) -> list[str]:
        """http(s) URLs only; relative ones (not allowed, but they occur)
        are resolved against the sitemap's URL."""
        result = []
        for location in locations:
            url = urljoin(sitemap_url, location)
            parts = urlparse(url)
            if parts.scheme in ("http", "https") and parts.netloc:
                result.append(url)
        return result

    async def _http_fetch(self, url: str) -> bytes:
        if self.session is not None:
            return await self._get(self.session, url)
        async with aiohttp.ClientSession() as session:
            return await self._get(session, url)

    async def _get(self, session: aiohttp.ClientSession, url: str) -> bytes:
        headers = {"User-Agent": self.user_agent} if self.user_agent else {}
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        async with session.get(url, headers=headers, timeout=timeout) as resp:
            resp.raise_for_status()  # RetryStrategy classifies the status
            body, too_big = await read_limited(resp, self.MAX_SIZE)
            if too_big:
                raise ValueError(f"sitemap larger than {self.MAX_SIZE} bytes")
            return body
