"""A generated test site for benchmarks: N pages, each answered after a delay.

    python benchmarks/fake_site.py --port 8080 --pages 1000 --latency 0.05

Page i links to pages 10*i+1 ... 10*i+10 (a tree: depth 3 reaches 1111
pages) and to the first 5 pages (links seen again). A page is about 15 KB of
HTML: title, meta, headings, paragraphs, a table, a list, images. The delay
plays a real server and the network: the crawler waits for it.
"""

import argparse
import asyncio
import random
from functools import lru_cache

from aiohttp import web

WORDS = (
    "crawler async page link queue domain robots request response parser "
    "storage report quote author tag python network server latency data"
).split()


@lru_cache(maxsize=None)
def page_html(i: int, pages: int) -> str:
    rnd = random.Random(i)  # the same page every time
    text = lambda n: " ".join(rnd.choice(WORDS) for _ in range(n))  # noqa: E731
    children = [c for c in range(10 * i + 1, 10 * i + 11) if c < pages]
    links = "".join(f'<li><a href="/page/{c}">Page {c}</a></li>' for c in children)
    nav = "".join(f'<a href="/page/{n}">Top {n}</a> ' for n in range(5))
    paragraphs = "".join(f"<p>{text(60)}</p>" for _ in range(20))
    rows = "".join(
        "<tr>" + "".join(f"<td>{text(2)}</td>" for _ in range(4)) + "</tr>"
        for _ in range(10)
    )
    images = "".join(f'<img src="/img/{i}-{k}.png" alt="{text(3)}">' for k in range(5))
    return f"""<!DOCTYPE html>
<html><head><title>Page {i}: {text(4)}</title>
<meta name="description" content="{text(15)}">
<meta name="keywords" content="{', '.join(rnd.sample(WORDS, 5))}">
</head><body>
<nav>{nav}</nav>
<h1>Page {i}</h1><h2>{text(5)}</h2>
{paragraphs}
<table><tr><th>A</th><th>B</th><th>C</th><th>D</th></tr>{rows}</table>
<ul>{links}</ul>
{images}
</body></html>"""


def make_app(pages: int, latency: float) -> web.Application:
    async def page(request):
        i = int(request.match_info["i"])
        if i >= pages:
            raise web.HTTPNotFound()
        if latency:
            await asyncio.sleep(latency)
        return web.Response(text=page_html(i, pages), content_type="text/html")

    async def robots(request):
        return web.Response(text="User-agent: *\nAllow: /\n")

    app = web.Application()
    app.router.add_get("/page/{i:\\d+}", page)
    app.router.add_get("/robots.txt", robots)
    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--pages", type=int, default=1000)
    parser.add_argument("--latency", type=float, default=0.05, help="seconds")
    args = parser.parse_args()
    web.run_app(
        make_app(args.pages, args.latency),
        host="127.0.0.1",
        port=args.port,
        print=None,
        access_log=None,
    )


if __name__ == "__main__":
    main()
