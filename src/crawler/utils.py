import asyncio
import itertools
import logging
import random
import re
import time
from collections import Counter, defaultdict, deque
from contextlib import asynccontextmanager
from functools import lru_cache
from urllib.parse import urlparse

import aiohttp

logger = logging.getLogger(__name__)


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
            return self._result(robots_url, status, "parsed", groups)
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
            body = await resp.content.read(self.MAX_SIZE)
            return resp.status, body.decode("utf-8", errors="replace")

    @staticmethod
    def _result(robots_url, status, mode, groups=()) -> dict:
        return {
            "robots_url": robots_url,
            "status": status,
            "mode": mode,  # "parsed", "allow_all" or "disallow_all"
            "groups": list(groups),
        }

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
