"""Crawl statistics and how they are shown.

CrawlerStats        counts pages, requests, status codes, domains
ProgressBar         live progress line: bar, speed, ETA
export_to_json, export_to_html   the report as files
"""

import json
import logging
import math
import shutil
import sys
import time
from collections import Counter, deque
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from urllib.parse import urlparse

# ============================================================================
# Statistics
#
# Crawl statistics for reports: pages, requests, status codes, domains (day 7).
# ============================================================================


class CrawlerStats:
    """Collects events of one crawl and sums them up in get_stats().

    Two levels are counted separately:

    - pages: a page is successful or failed once, after all its retries;
      pages blocked by robots.txt are counted apart, they are not failures.
    - requests: every HTTP attempt, retries too. A response's status code
      goes to status_codes (so a 503 that was retried is visible there);
      an attempt without a response (timeout, DNS error) goes to
      errors_without_response by error type.

    AsyncCrawler calls the record_* methods; clock is replaceable for tests.
    """

    def __init__(self, clock=time.monotonic):
        self._clock = clock
        self.started_at = datetime.now(timezone.utc)
        self.finished_at: datetime | None = None
        self._start = clock()
        self._end: float | None = None

        self.successful = 0
        self.failed = 0
        self.blocked = 0
        self.page_time_total = 0.0  # seconds spent on pages, waits and retries included
        self.successful_requests = 0
        self.failed_requests = 0
        self.status_codes: Counter[int] = Counter()
        self.errors_without_response: Counter[str] = Counter()
        self._domains: dict[str, Counter[str]] = {}
        self._finished_at: list[float] = []  # seconds from start, per page

    # --- events ---

    def record_page(self, url: str, ok: bool, seconds: float) -> None:
        """A page is done: downloaded and parsed, or failed after retries."""
        if ok:
            self.successful += 1
        else:
            self.failed += 1
        self.page_time_total += seconds
        self._domain(url)["successful" if ok else "failed"] += 1
        self._finished_at.append(self._clock() - self._start)

    def record_blocked(self, url: str) -> None:
        self.blocked += 1
        self._domain(url)["blocked"] += 1

    def record_response(self, status: int) -> None:
        """An HTTP response arrived; 2xx and 3xx count as successful."""
        self.status_codes[status] += 1
        if status < 400:
            self.successful_requests += 1
        else:
            self.failed_requests += 1

    def record_no_response(self, error_type: str) -> None:
        """An attempt failed before a response: timeout, DNS, connection."""
        self.failed_requests += 1
        self.errors_without_response[error_type] += 1

    def finish(self) -> None:
        """Stop the clock; elapsed no longer grows."""
        if self._end is None:
            self._end = self._clock()
            self.finished_at = datetime.now(timezone.utc)

    # --- results ---

    @property
    def total_pages(self) -> int:
        """Pages processed: successful + failed (blocked ones are not)."""
        return self.successful + self.failed

    @property
    def requests(self) -> int:
        return self.successful_requests + self.failed_requests

    @property
    def elapsed(self) -> float:
        end = self._end if self._end is not None else self._clock()
        return end - self._start

    @property
    def pages_per_sec(self) -> float:
        return _ratio(self.total_pages, self.elapsed)

    def timeline(self, buckets: int = 20) -> list[dict]:
        """Pages finished per time interval: the crawl split into equal parts.

        [{"start": 0.0, "end": 1.5, "pages": 4}, ...]; empty before any page.
        """
        if not self._finished_at or buckets < 1:
            return []
        span = max(self.elapsed, max(self._finished_at))
        if span <= 0:
            return [{"start": 0.0, "end": 0.0, "pages": len(self._finished_at)}]
        width = span / buckets
        counts = [0] * buckets
        for offset in self._finished_at:
            counts[min(int(offset / width), buckets - 1)] += 1
        return [
            {"start": i * width, "end": (i + 1) * width, "pages": count}
            for i, count in enumerate(counts)
        ]

    def top_domains(self, limit: int = 10) -> list[dict]:
        """Domains with the most processed pages, most first."""
        rows = [
            {
                "domain": domain,
                "pages": counts["successful"] + counts["failed"],
                "successful": counts["successful"],
                "failed": counts["failed"],
                "blocked": counts["blocked"],
            }
            for domain, counts in self._domains.items()
        ]
        # equal counts: alphabetical, so the order does not depend on timing
        rows.sort(key=lambda row: (-row["pages"], row["domain"]))
        return rows[:limit]

    def get_stats(self, top: int = 10) -> dict:
        elapsed = self.elapsed
        return {
            "total_pages": self.total_pages,
            "successful": self.successful,
            "failed": self.failed,
            "blocked": self.blocked,
            "success_rate": _ratio(self.successful, self.total_pages),
            "requests": self.requests,
            "successful_requests": self.successful_requests,
            "failed_requests": self.failed_requests,
            "status_codes": dict(sorted(self.status_codes.items())),
            "errors_without_response": dict(self.errors_without_response),
            "pages_per_sec": self.pages_per_sec,
            "requests_per_sec": _ratio(self.requests, elapsed),
            "avg_page_time": _ratio(self.page_time_total, self.total_pages),
            "top_domains": self.top_domains(top),
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "elapsed": elapsed,
        }

    def _domain(self, url: str) -> Counter[str]:
        return self._domains.setdefault(urlparse(url).netloc, Counter())


def _ratio(part: float, whole: float) -> float:
    return part / whole if whole > 0 else 0.0


# ============================================================================
# Progress
#
# Live progress of a crawl (day 7): bar, percent, speed, ETA, active tasks.
#
#     [##########..............]  42%  42/100 pages | 3.1 pages/s | ETA 0:19 |
#     active 6 (downloading 4) | queued 230 | errors 2 | blocked 1 | 13.5 s
#
# In a terminal the line is redrawn in place. When the output goes to a file
# or a pipe, a new line is printed every time instead (a log of the progress).
#
# ConsoleHandler prints log messages above the bar instead of in the middle
# of it: it erases the bar, prints the message and draws the bar again.
# ============================================================================


class ProgressBar:
    """Draws the progress line from AsyncCrawler.get_crawl_stats().

    The total is not known in advance: links are found during the crawl.
    The estimate is "done + in progress + queued", but not more than
    max_pages; it grows while pages with new links are found.
    """

    active: "ProgressBar | None" = None  # the bar on the screen, for ConsoleHandler

    def __init__(
        self,
        stream=None,
        width: int = 24,
        live: bool | None = None,
        speed_window: float = 10.0,
        clock=time.monotonic,
    ):
        self.stream = stream if stream is not None else sys.stderr
        self.width = width
        self.live = self._is_terminal(self.stream) if live is None else live
        self.speed_window = speed_window
        self.clock = clock
        self._history: deque[tuple[float, int]] = deque()  # (time, pages done)
        self._line = ""  # what is on the screen now (live mode)

    # Numbers

    @staticmethod
    def total(stats: dict) -> int:
        done = stats["processed"] + stats["failed"]
        expected = done + stats["in_progress"] + stats["queued"]
        return max(done, min(stats["max_pages"], expected))

    def speed(self, stats: dict) -> float:
        """Pages per second over the last speed_window seconds.

        The recent speed predicts the end better than the average since the
        start: the first seconds go to robots.txt, sitemaps and slow starts.
        """
        now, done = self.clock(), stats["processed"] + stats["failed"]
        history = self._history
        history.append((now, done))
        while len(history) > 2 and now - history[1][0] >= self.speed_window:
            history.popleft()
        start, done_at_start = history[0]
        if now - start < 1.0:  # too short to measure: the average
            return stats["pages_per_sec"]
        return (done - done_at_start) / (now - start)

    @staticmethod
    def eta(remaining: int, speed: float) -> float | None:
        if remaining <= 0:
            return 0.0
        return remaining / speed if speed > 0 else None

    # Text

    def render(self, stats: dict, finished: bool = False) -> str:
        done = stats["processed"] + stats["failed"]
        total = self.total(stats)
        share = done / total if total else 1.0
        filled = round(share * self.width)
        speed = stats["pages_per_sec"] if finished else self.speed(stats)
        parts = [
            f"[{'#' * filled}{'.' * (self.width - filled)}] {share:4.0%}  "
            f"{done}/{total} pages",
            f"{speed:.1f} pages/s",
        ]
        if not finished:
            parts += [
                f"ETA {format_duration(self.eta(total - done, speed))}",
                f"active {stats['in_progress']} "
                f"(downloading {stats['active_requests']})",
                f"queued {stats['queued']}",
            ]
        parts += [
            f"errors {stats['failed']}",
            f"blocked {stats['blocked']}",
            f"{stats['elapsed']:.1f} s",
        ]
        return " | ".join(parts)

    # Output

    def update(self, stats: dict) -> None:
        line = self.render(stats)
        if self.live:
            ProgressBar.active = self
            self._draw(self._fit(line))
        else:
            self._write(line + "\n")

    def finish(self, stats: dict) -> None:
        """The last line: final numbers, then a line break."""
        line = self.render(stats, finished=True)
        if self.live:
            self._draw(self._fit(line))
            self._write("\n")
            self._line = ""
        else:
            self._write(line + "\n")
        if ProgressBar.active is self:
            ProgressBar.active = None

    def clear(self) -> None:
        """Erase the line (live mode), e.g. before a log message."""
        if self._line:
            self._write("\r" + " " * len(self._line) + "\r")

    def redraw(self) -> None:
        if self._line:
            self._write(self._line)

    def _draw(self, line: str) -> None:
        # \r returns to the start of the line; spaces erase what is left of
        # a longer previous line. No ANSI codes: they need setup on Windows.
        padding = " " * max(0, len(self._line) - len(line))
        self._write("\r" + line + padding)
        self._line = line

    def _fit(self, line: str) -> str:
        # A line wider than the terminal wraps, and \r then returns only to
        # the start of its last part: the bar would print over and over.
        columns = shutil.get_terminal_size().columns - 1
        return line if len(line) <= columns else line[: columns - 1] + "…"

    def _write(self, text: str) -> None:
        try:
            self.stream.write(text)
            self.stream.flush()
        except (OSError, ValueError):  # closed or broken output: not our problem
            pass

    @staticmethod
    def _is_terminal(stream) -> bool:
        try:
            return stream.isatty()
        except (AttributeError, ValueError):
            return False


def format_duration(seconds: float | None) -> str:
    """0:07, 1:05, 1:02:03; '?' when unknown."""
    if seconds is None:
        return "?"
    minutes, secs = divmod(round(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


class ConsoleHandler(logging.StreamHandler):
    """Log messages for the screen that do not break the progress line."""

    def emit(self, record: logging.LogRecord) -> None:
        bar = ProgressBar.active
        if bar is None or bar.stream is not self.stream:
            super().emit(record)
            return
        bar.clear()
        super().emit(record)
        bar.redraw()


# ============================================================================
# Report
#
# Crawl report: statistics as JSON and as a self-contained HTML page (day 7).
#
# The HTML report needs no internet and no JavaScript libraries: charts are
# HTML elements sized in percent, a few lines of inline JavaScript show
# tooltips. Every chart has its numbers in a table under it as well.
# ============================================================================


TABLE_LIMIT = 100  # rows of failed / blocked pages in the HTML report


def export_to_json(report: dict, filename: str | Path) -> Path:
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=json_default),
        encoding="utf-8",
    )
    return path


def export_to_html(report: dict, filename: str | Path) -> Path:
    path = Path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render_html(report), encoding="utf-8")
    return path


def json_default(value):
    """For json.dumps(default=...): datetimes (crawled_at) as ISO strings."""
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


# --- HTML ---------------------------------------------------------------------------


def render_html(report: dict) -> str:
    stats = report["stats"]
    sections = [
        _header(report),
        _tiles(stats, report["errors"]),
        _timeline_chart(report["timeline"]),
        _status_chart(stats),
        _domains_chart(stats["top_domains"]),
        _errors_section(report["errors"]),
        _pages_table(
            "Failed pages",
            report["failed_pages"],
            ["Page", "Error", "Attempts"],
            lambda url, d: [url, d["message"], d["attempts"]],
        ),
        _pages_table(
            "Blocked by robots.txt",
            report["blocked_pages"],
            ["Page", "User-Agent"],
            lambda url, agent: [url, agent],
        ),
        _settings_section(report),
    ]
    body = "\n".join(section for section in sections if section)
    return _PAGE.format(title="Crawl report", style=_STYLE, body=body, script=_SCRIPT)


def _header(report: dict) -> str:
    stats = report["stats"]
    start_urls = ", ".join(report["settings"]["start_urls"]) or "—"
    return f"""
<header>
  <h1>Crawl report</h1>
  <p class="sub">{escape(start_urls)}</p>
  <p class="sub">Started {escape(_time(stats["started_at"]))}, finished
  {escape(_time(stats["finished_at"]))} · report generated
  {escape(_time(report["generated_at"]))}</p>
</header>"""


def _tiles(stats: dict, errors: dict) -> str:
    tiles = [
        ("Pages processed", _int(stats["total_pages"])),
        ("Success rate", _percent(stats["success_rate"])),
        ("Failed pages", _int(stats["failed"])),
        ("Blocked by robots.txt", _int(stats["blocked"])),
        ("Requests", _int(stats["requests"])),
        ("Retries", _int(errors.get("retries", 0))),
        ("Crawl time", _seconds(stats["elapsed"])),
        ("Speed", f"{stats['pages_per_sec']:.1f} pages/s"),
    ]
    items = "".join(
        f'<div class="tile"><div class="label">{escape(label)}</div>'
        f'<div class="value">{escape(value)}</div></div>'
        for label, value in tiles
    )
    return f'<section class="tiles">{items}</section>'


def _timeline_chart(timeline: list[dict]) -> str:
    if not timeline:
        return ""
    top = _nice_ceiling(max(bucket["pages"] for bucket in timeline))
    columns = []
    for bucket in timeline:
        period = f"{_seconds(bucket['start'])} – {_seconds(bucket['end'])}"
        tip = f"{bucket['pages']} pages\n{period}"
        height = bucket["pages"] / top * 100
        columns.append(
            f'<div class="col-slot" tabindex="0" data-tip="{escape(tip)}">'
            f'<div class="col" style="height:{height:.2f}%"></div></div>'
        )
    grid = "".join(
        f'<div class="gridline" style="bottom:{value / top * 100:.2f}%">'
        f"<span>{_int(value)}</span></div>"
        for value in (0, top / 2, top)
        if value == int(value)
    )
    rows = [
        [f"{_seconds(b['start'])} – {_seconds(b['end'])}", b["pages"]] for b in timeline
    ]
    return _card(
        "Pages finished over time",
        f"Pages done in each 1/{len(timeline)} of the crawl",
        f"""<div class="columns-chart">
  <div class="plot">{grid}<div class="columns">{''.join(columns)}</div></div>
  <div class="x-axis"><span>0 s</span><span>{escape(_seconds(timeline[-1]['end']))}</span></div>
</div>""",
        _table(["Interval", "Pages"], rows),
    )


def _status_chart(stats: dict) -> str:
    rows = [(f"HTTP {code}", count) for code, count in stats["status_codes"].items()]
    rows += [
        (f"No response: {name}", count)
        for name, count in sorted(stats["errors_without_response"].items())
    ]
    if not rows:
        return ""
    top = max(count for _, count in rows)
    bars = "".join(
        _bar_row(label, [("s1", count)], top, f"{count} responses\n{label}")
        for label, count in rows
    )
    return _card(
        "Responses by status code",
        "Every HTTP attempt, retries included",
        f'<div class="bars">{bars}</div>',
        _table(["Response", "Attempts"], [list(row) for row in rows]),
    )


_DOMAIN_SERIES = [
    ("successful", "Successful", "s1"),
    ("failed", "Failed", "s2"),
    ("blocked", "Blocked", "s3"),
]


def _domains_chart(domains: list[dict]) -> str:
    if not domains:
        return ""
    top = max(row["pages"] + row["blocked"] for row in domains)
    bars = []
    for row in domains:
        parts = [(css, row[key]) for key, _, css in _DOMAIN_SERIES]
        tip = row["domain"] + "".join(
            f"\n{label}: {row[key]}" for key, label, _ in _DOMAIN_SERIES
        )
        bars.append(_bar_row(row["domain"], parts, top, tip))
    legend = "".join(
        f'<span class="key"><span class="swatch {css}"></span>{label}</span>'
        for _, label, css in _DOMAIN_SERIES
    )
    rows = [
        [row["domain"], row["pages"], row["successful"], row["failed"], row["blocked"]]
        for row in domains
    ]
    return _card(
        "Top domains",
        "Pages per site; blocked pages are not processed",
        f'<div class="legend">{legend}</div><div class="bars">{"".join(bars)}</div>',
        _table(["Domain", "Pages", "Successful", "Failed", "Blocked"], rows),
    )


def _bar_row(label: str, parts: list[tuple[str, int]], top: int, tip: str) -> str:
    """One horizontal bar: label, segments (css class, value), total at the tip."""
    total = sum(value for _, value in parts)
    segments = "".join(
        f'<div class="seg {css}" style="flex-grow:{value}"></div>'
        for css, value in parts
        if value > 0
    )
    width = total / top * 100 if top else 0
    return (
        f'<div class="bar-row" tabindex="0" data-tip="{escape(tip)}">'
        f'<div class="bar-label" title="{escape(label)}">{escape(label)}</div>'
        f'<div class="track"><div class="bar" style="width:{width:.2f}%">{segments}</div>'
        f'<span class="bar-value">{_int(total)}</span></div></div>'
    )


def _errors_section(errors: dict) -> str:
    rows = [
        ["Pages sent to download", errors.get("calls", 0)],
        ["Retries", errors.get("retries", 0)],
        ["Pages loaded only after a retry", errors.get("succeeded_after_retry", 0)],
        ["Average retry (pause + attempt)", _seconds(errors.get("avg_retry_time"))],
        ["Circuit breaker opened", errors.get("circuits_opened", 0)],
    ]
    attempts = sorted(errors.get("errors_by_type", {}).items(), key=lambda kv: -kv[1])
    final = sorted(errors.get("failed_by_type", {}).items(), key=lambda kv: -kv[1])
    return _card(
        "Errors and retries",
        "",
        '<div class="two">'
        + _table(["", "Value"], rows)
        + _table(
            ["Failed attempts by type", "Count"],
            [list(r) for r in attempts] or [["none", 0]],
        )
        + _table(
            ["Failed pages by type", "Count"], [list(r) for r in final] or [["none", 0]]
        )
        + "</div>",
    )


def _pages_table(title: str, pages: dict, headers: list[str], row) -> str:
    if not pages:
        return ""
    items = list(pages.items())
    rows = [row(url, value) for url, value in items[:TABLE_LIMIT]]
    note = ""
    if len(items) > TABLE_LIMIT:
        note = (
            f"First {TABLE_LIMIT} of {len(items)}; all of them are in the JSON export."
        )
    return _card(
        f"{title} ({len(items)})", note, _table(headers, rows, link_first=True)
    )


def _settings_section(report: dict) -> str:
    settings = report["settings"]
    rows = [
        [key.replace("_", " "), _plain(value)]
        for key, value in settings.items()
        if key != "start_urls"
    ]
    sitemaps = report.get("sitemaps") or {}
    if any(sitemaps.values()):
        loaded, failed = sitemaps["loaded"], sitemaps["failed"]
        rows.append(["sitemaps loaded / failed", f"{loaded} / {failed}"])
    return _card("Settings", "", _table(["Setting", "Value"], rows)) + _storage_section(
        report.get("storage")
    )


def _storage_section(storage: dict | None) -> str:
    if not storage:  # {name: stats} of each file
        return ""
    rows = [
        [name, s["saved"], s["failed"], s["batches"], s["write_errors"]]
        for name, s in storage.items()
    ]
    return _card(
        "Saved data",
        "Records written by each storage",
        _table(["Storage", "Saved", "Lost", "Batches", "Write errors"], rows),
    )


def _card(title: str, subtitle: str, content: str, table: str = "") -> str:
    details = (
        f"<details><summary>Show as table</summary>{table}</details>" if table else ""
    )
    sub = f'<p class="sub">{escape(subtitle)}</p>' if subtitle else ""
    return f'<section class="card"><h2>{escape(title)}</h2>{sub}{content}{details}</section>'


def _table(headers: list[str], rows: list[list], link_first: bool = False) -> str:
    numeric_columns = {
        i for i in range(len(headers)) if rows and all(_is_number(r[i]) for r in rows)
    }
    head = "".join(
        f'<th class="{"num" if i in numeric_columns else ""}">{escape(str(h))}</th>'
        for i, h in enumerate(headers)
    )
    body = []
    for row in rows:
        cells = []
        for i, value in enumerate(row):
            text = escape(value if isinstance(value, str) else _plain(value))
            if i == 0 and link_first:
                text = f'<a href="{text}" rel="noreferrer">{text}</a>'
            numeric = i in numeric_columns
            cells.append(f'<td class="{"num" if numeric else ""}">{text}</td>')
        body.append(f"<tr>{''.join(cells)}</tr>")
    return (
        f"<table><thead><tr>{head}</tr></thead><tbody>{''.join(body)}</tbody></table>"
    )


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


# --- formatting --------------------------------------------------------------------


def _int(value: float) -> str:
    return f"{value:,.0f}".replace(",", " ")


def _percent(value: float) -> str:
    return f"{value * 100:.1f}%"


def _seconds(value: float | None) -> str:
    if value is None:
        return "—"
    if value < 60:
        return f"{value:.1f} s"
    minutes, seconds = divmod(round(value), 60)
    return f"{minutes} min {seconds:02d} s"


def _time(value: str | None) -> str:
    if not value:
        return "—"
    moment = datetime.fromisoformat(value).astimezone(timezone.utc)
    return moment.strftime("%Y-%m-%d %H:%M:%S UTC")


def _plain(value) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, float):
        return f"{value:g}"
    if isinstance(value, (list, tuple)):
        return ", ".join(map(str, value)) or "—"
    return str(value)


def _nice_ceiling(value: float) -> int:
    """Axis top: 1, 2, 5, 10, 20, 50, ... at least value; even, so value/2 is whole."""
    if value <= 2:
        return 2
    magnitude = 10 ** math.floor(math.log10(value))
    for step in (1, 2, 5, 10):
        if step * magnitude >= value:
            return max(2, step * magnitude)
    return 10 * magnitude


# --- page template ---------------------------------------------------------------------

_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>{style}</style>
</head>
<body class="viz-root">
<main>
{body}
</main>
<div id="tip" role="tooltip" hidden></div>
<script>{script}</script>
</body>
</html>
"""

# Colors: the dataviz reference palette, categorical slots 1-3 (validated as a
# set in both light and dark mode), text inks and hairlines from the same file.
_STYLE = """
.viz-root {
  color-scheme: light;
  --page: #f9f9f9; --surface: #ffffff;
  --ink: #191919; --ink-2: #666666;
  --grid: #e7e7e7; --axis: #c2c2c2; --border: rgba(11,11,11,0.10);
  --s1: #257de0; --s2: #f47230; --s3: #00b894;
}
@media (prefers-color-scheme: dark) {
  .viz-root {
    color-scheme: dark;
    --page: #0b0b0b; --surface: #191919;
    --ink: #efefef; --ink-2: #9c9c9c;
    --grid: #303030; --axis: #474747; --border: rgba(255,255,255,0.10);
    --s1: #338ced; --s2: #e76624; --s3: #00a888;
  }
}
* { box-sizing: border-box; }
body { margin: 0; background: var(--page); color: var(--ink);
  font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
main { max-width: 1040px; margin: 0 auto; padding: 32px 20px 64px; }
h1 { font-size: 24px; margin: 0 0 4px; font-weight: 600; }
h2 { font-size: 16px; margin: 0 0 2px; font-weight: 600; }
.sub { color: var(--ink-2); margin: 0 0 4px; overflow-wrap: anywhere; }
header { margin-bottom: 20px; }
.tiles { display: grid; grid-template-columns: repeat(auto-fill, minmax(170px, 1fr));
  gap: 12px; margin-bottom: 16px; }
.tile, .card { background: var(--surface); border: 1px solid var(--border);
  border-radius: 10px; }
.tile { padding: 12px 14px; }
.tile .label { color: var(--ink-2); font-size: 13px; }
.tile .value { font-size: 22px; font-weight: 600; margin-top: 2px; }
.card { padding: 18px 20px; margin-bottom: 16px; }
.card > .sub { margin-bottom: 14px; }

.bars { display: grid; gap: 6px; margin-top: 8px; }
.bar-row { display: grid; grid-template-columns: minmax(120px, 220px) 1fr;
  align-items: center; gap: 12px; border-radius: 4px; outline: none; }
.bar-row:hover .bar, .bar-row:focus-visible .bar { filter: brightness(1.12); }
.bar-row:focus-visible { box-shadow: 0 0 0 2px var(--s1); }
.bar-label { color: var(--ink-2); white-space: nowrap; overflow: hidden;
  text-overflow: ellipsis; text-align: right; }
.track { display: flex; align-items: center; gap: 8px; min-height: 24px;
  border-left: 1px solid var(--axis); }
.bar { display: flex; gap: 2px; height: 16px; min-width: 2px; }
.seg { min-width: 2px; }
.seg:last-child { border-radius: 0 4px 4px 0; }
.bar-value { font-variant-numeric: tabular-nums; white-space: nowrap; }
.s1 { background: var(--s1); } .s2 { background: var(--s2); } .s3 { background: var(--s3); }

.legend { display: flex; gap: 16px; color: var(--ink-2); font-size: 13px; }
.key { display: inline-flex; align-items: center; gap: 6px; }
.swatch { width: 10px; height: 10px; border-radius: 2px; display: inline-block; }

.columns-chart { margin: 12px 0 0 36px; }
.plot { position: relative; height: 180px; border-bottom: 1px solid var(--axis); }
.gridline { position: absolute; left: 0; right: 0; border-top: 1px solid var(--grid); }
.gridline span { position: absolute; right: calc(100% + 8px); top: -9px;
  color: var(--ink-2); font-size: 12px; font-variant-numeric: tabular-nums; }
.columns { position: absolute; inset: 0; display: flex; align-items: flex-end; gap: 2px; }
.col-slot { flex: 1; height: 100%; display: flex; align-items: flex-end;
  justify-content: center; outline: none; }
.col { width: 100%; max-width: 24px; background: var(--s1); border-radius: 4px 4px 0 0; }
.col-slot:hover .col, .col-slot:focus-visible .col { filter: brightness(1.12); }
.col-slot:focus-visible { box-shadow: inset 0 0 0 2px var(--s1); border-radius: 4px; }
.x-axis { display: flex; justify-content: space-between; color: var(--ink-2);
  font-size: 12px; margin-top: 4px; }

details { margin-top: 14px; }
summary { color: var(--ink-2); cursor: pointer; font-size: 13px; }
table { border-collapse: collapse; width: 100%; margin-top: 8px; font-size: 13px; }
th { text-align: left; color: var(--ink-2); font-weight: 500;
  border-bottom: 1px solid var(--axis); padding: 6px 8px; }
td { border-bottom: 1px solid var(--grid); padding: 6px 8px; vertical-align: top;
  overflow-wrap: anywhere; }
th.num { text-align: right; }
td.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
a { color: inherit; }
.two { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 20px; align-items: start; }

#tip { position: fixed; pointer-events: none; z-index: 10; background: var(--surface);
  color: var(--ink); border: 1px solid var(--border); border-radius: 8px;
  padding: 8px 10px; box-shadow: 0 4px 16px rgba(0,0,0,.18); font-size: 13px;
  max-width: 320px; }
#tip strong { display: block; font-size: 15px; }
#tip span { color: var(--ink-2); display: block; overflow-wrap: anywhere; }
"""

# Tooltip for marks with data-tip: first line is the value (strong), the rest
# is the label. Text goes in with textContent, never as HTML.
_SCRIPT = """
(() => {
  const tip = document.getElementById("tip");
  function show(mark, x, y) {
    const [value, ...rest] = mark.dataset.tip.split("\\n");
    tip.replaceChildren();
    const strong = document.createElement("strong");
    strong.textContent = value;
    tip.append(strong);
    for (const line of rest) {
      const span = document.createElement("span");
      span.textContent = line;
      tip.append(span);
    }
    tip.hidden = false;
    const box = tip.getBoundingClientRect();
    tip.style.left = Math.min(x + 14, innerWidth - box.width - 8) + "px";
    tip.style.top = Math.max(8, y - box.height - 10) + "px";
  }
  for (const mark of document.querySelectorAll("[data-tip]")) {
    mark.addEventListener("pointermove", (e) => show(mark, e.clientX, e.clientY));
    mark.addEventListener("pointerleave", () => { tip.hidden = true; });
    mark.addEventListener("focus", () => {
      const r = mark.getBoundingClientRect();
      show(mark, r.left + r.width / 2, r.top);
    });
    mark.addEventListener("blur", () => { tip.hidden = true; });
  }
})();
"""
