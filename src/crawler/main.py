import asyncio
import logging
import time

import aiohttp

logger = logging.getLogger(__name__)


class AsyncCrawler:
    def __init__(self, max_concurrent: int = 10):
        self.max_concurrent = max_concurrent
        self._session = None
        self._sites = None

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
                limit_per_host=10,
            )
            self._session = aiohttp.ClientSession(
                connector=self._connector,
                timeout=self._timeout,
            )
        return self._session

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

    async def fetch_url(self, url: str) -> str:
        async with self._get_session().get(url) as resp:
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


DEMO_URLS = [
    "https://example.com",
    "https://www.python.org",
    "https://httpbin.org/html",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/status/404",
    "https://httpbin.org/status/500",
    "https://this-domain-does-not-exist.invalid",
    "http://10.255.255.1"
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


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    par_results, par_time = await run_crawl(DEMO_URLS, max_concurrent=5)
    seq_results, seq_time = await run_crawl(DEMO_URLS, max_concurrent=1)

    print_report("Parallel (5 workers)", DEMO_URLS, par_results, par_time)
    print_report("Sequential (1 worker)", DEMO_URLS, seq_results, seq_time)
    print(
        f"\nParallel: {par_time:.2f} s, sequential: {seq_time:.2f} s, "
        f"speedup x{seq_time / par_time:.1f}"
    )


if __name__ == "__main__":
    asyncio.run(main())
