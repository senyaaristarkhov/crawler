import asyncio
import itertools
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from urllib.parse import urlparse


class CrawlerQueue():
    def __init__(self):
        self._queue = asyncio.PriorityQueue()
        self._counter = itertools.count()
        self._seen: set[str] = set()
        self._in_progress: set[str] = set()
        self._processed: set[str] = set()
        self._failed: dict[str, str] = {}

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

    def get_stats(self) -> dict:
        return {
            "queued": self._queue.qsize(),
            "in_progress": len(self._in_progress),
            "processed": len(self._processed),
            "failed": len(self._failed),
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
        self._domain_semaphores: defaultdict[str, asyncio.Semaphore] = (
            defaultdict(lambda: asyncio.Semaphore(self.max_per_domain))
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
