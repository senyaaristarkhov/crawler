import asyncio
import json
import logging
import time

import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urldefrag, urljoin, urlparse

logger = logging.getLogger(__name__)


class AsyncCrawler:
    def __init__(self, max_concurrent: int = 10):
        self.max_concurrent = max_concurrent
        self._session = None
        self._sites = None
        self.parser = HTMLParser()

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


if __name__ == "__main__":
    asyncio.run(main())
