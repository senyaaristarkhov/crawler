"""Settings of the crawler: a YAML/JSON file -> CrawlerConfig.

    config = load_config("config.yaml")     # or .json
    crawler = AdvancedCrawler(config)       # main.py builds the crawler
    await crawler.crawl()

Only settings live here: this module does not know the crawler classes
(main.py imports it, not the other way round). setup_logging() applies the
logging settings.
"""

import difflib
import functools
import json
import logging
import re
import sys
import types
import typing
from dataclasses import asdict, dataclass, field, fields
from logging.handlers import RotatingFileHandler
from pathlib import Path
from urllib.parse import urlparse

import yaml

from models import CSVStorage, JSONStorage, MultiStorage, SQLiteStorage
from stats import ConsoleHandler
from utils import DEFAULT_USER_AGENT, CircuitBreaker, RetryStrategy

# ============================================================================
# Configuration file
#
# Crawler configuration: a YAML or JSON file -> CrawlerConfig.
#
# Every setting has a default, so a file may contain only what it changes.
# Unknown keys, wrong types and values out of range are errors that name
# the setting ("crawl: unknown setting 'max_pgaes', did you mean
# 'max_pages'?"): a typo must not be silently ignored.
# ============================================================================


class ConfigError(ValueError):
    """A configuration file or value is wrong; the message says what and where."""


# --- sections ---------------------------------------------------------------------------


@dataclass
class CrawlSettings:
    max_pages: int = 100
    max_depth: int = 3
    max_concurrent: int = 10
    max_per_domain: int = 2
    same_domain_only: bool = False
    use_sitemap: bool = False
    progress_interval: float | None = 1.0
    parse_workers: int = 0  # processes for HTML parsing; 0: in the crawler


@dataclass
class PolitenessSettings:
    respect_robots: bool = False
    rate_limit: float | None = None  # requests per second to one domain
    min_delay: float = 0.0
    jitter: float = 0.0
    user_agent: str = DEFAULT_USER_AGENT
    rotate_user_agents: bool = False
    user_agents: list[str] | None = None


@dataclass
class FilterSettings:
    include: list[str] = field(default_factory=list)
    exclude: list[str] | None = None  # None: skip links to files (pdf, images, ...)


@dataclass
class RetrySettings:
    max_retries: int = 3
    backoff_factor: float = 2.0
    base_delay: float = 1.0
    max_delay: float = 30.0


@dataclass
class TimeoutSettings:
    total: float | None = 30.0
    connect: float | None = 5.0
    read: float | None = 10.0
    growth: float = 1.5


@dataclass
class CircuitBreakerSettings:
    enabled: bool = False
    failure_rate: float = 0.5
    window: int = 10
    min_requests: int = 5
    recovery_time: float = 30.0


@dataclass
class OutputSettings:
    files: list[str] = field(default_factory=list)  # format by extension
    batch_size: int = 100
    keep_pages: bool = True  # whole pages in crawler.processed_urls
    report_html: str | None = None
    report_json: str | None = None


@dataclass
class SessionSettings:
    proxies: list[str] = field(default_factory=list)  # several: in turns
    headers: dict[str, str] = field(default_factory=dict)
    cookies: dict[str, dict[str, str]] = field(default_factory=dict)  # per site
    cookies_file: str | None = None  # the session between runs
    use_cookies: bool = True


@dataclass
class LoggingSettings:
    level: str = "INFO"  # what goes to the log file
    console_level: str = "WARNING"  # what is printed
    file: str | None = None
    max_size_mb: float = 10.0  # then the file is renamed to .1 and a new one starts
    backup_count: int = 3  # old files kept: crawler.log.1 ... .3


@dataclass
class CrawlerConfig:
    start_urls: list[str] = field(default_factory=list)
    crawl: CrawlSettings = field(default_factory=CrawlSettings)
    politeness: PolitenessSettings = field(default_factory=PolitenessSettings)
    filters: FilterSettings = field(default_factory=FilterSettings)
    retry: RetrySettings = field(default_factory=RetrySettings)
    timeouts: TimeoutSettings = field(default_factory=TimeoutSettings)
    circuit_breaker: CircuitBreakerSettings = field(
        default_factory=CircuitBreakerSettings
    )
    output: OutputSettings = field(default_factory=OutputSettings)
    session: SessionSettings = field(default_factory=SessionSettings)
    logging: LoggingSettings = field(default_factory=LoggingSettings)

    @classmethod
    def from_dict(cls, data: dict | None) -> "CrawlerConfig":
        """Build from parsed YAML/JSON; ConfigError on unknown keys or types.

        Errors name the setting by its path: "crawl.max_pages: ..."."""
        return _build(cls, data or {}, "").validate()

    def to_dict(self) -> dict:
        return asdict(self)

    def get(self, dotted_key: str):
        """One setting, e.g. get("crawl.max_pages")."""
        return functools.reduce(getattr, dotted_key.split("."), self)

    def validate(self) -> "CrawlerConfig":
        """Check what the types do not: ranges, URLs, regular expressions,
        proxies, file formats, log levels. Returns self; ConfigError if wrong.

        from_dict() calls it; call it again after set().
        """
        for setting, ok, allowed in _RULES:
            value = self.get(setting)
            if value is not None and not ok(value):
                raise ConfigError(f"{setting}: must be {allowed}, not {value!r}")
        cb = self.circuit_breaker
        if cb.min_requests > cb.window:
            raise ConfigError(
                f"circuit_breaker.min_requests: must be at most window ({cb.window}), "
                f"not {cb.min_requests}"
            )
        for url in self.start_urls:
            parts = urlparse(url)
            if parts.scheme not in ("http", "https") or not parts.netloc:
                raise ConfigError(
                    f"start_urls: {url!r} is not an address like https://site.com/"
                )
        for name in ("include", "exclude"):
            for pattern in getattr(self.filters, name) or []:
                try:
                    re.compile(pattern)
                except re.error as e:
                    raise ConfigError(
                        f"filters.{name}: {pattern!r} is not a valid regular "
                        f"expression: {e}"
                    ) from e
        for proxy in self.session.proxies:
            if urlparse(proxy).scheme not in ("http", "https"):
                raise ConfigError(
                    f"session.proxies: {proxy!r} must start with http:// or https:// "
                    "(SOCKS is not supported)"
                )
        for path in self.output.files:
            _storage_format(path)
        _check_logging(self.logging)
        return self

    def set(self, dotted_key: str, value) -> None:
        """Override one setting, e.g. set("crawl.max_pages", 10); checks the type."""
        *sections, key = dotted_key.split(".")
        target = self
        for name in sections:
            target = getattr(target, name)
        _check_known(type(target), key, dotted_key.rpartition(".")[0])
        hints = typing.get_type_hints(type(target))
        setattr(target, key, _check_type(value, hints[key], dotted_key))

    # --- building the crawler ---

    def crawler_options(self) -> dict:
        """Arguments of AsyncCrawler(); the components are built here."""
        p, t, cb = self.politeness, self.timeouts, self.circuit_breaker
        return dict(
            max_concurrent=self.crawl.max_concurrent,
            max_depth=self.crawl.max_depth,
            max_per_domain=self.crawl.max_per_domain,
            requests_per_second=p.rate_limit,
            min_delay=p.min_delay,
            jitter=p.jitter,
            respect_robots=p.respect_robots,
            user_agent=p.user_agent,
            rotate_user_agents=p.rotate_user_agents,
            user_agents=p.user_agents,
            retry_strategy=RetryStrategy(
                max_retries=self.retry.max_retries,
                backoff_factor=self.retry.backoff_factor,
                base_delay=self.retry.base_delay,
                max_delay=self.retry.max_delay,
            ),
            total_timeout=t.total,
            connect_timeout=t.connect,
            read_timeout=t.read,
            timeout_growth=t.growth,
            circuit_breaker=(
                CircuitBreaker(
                    failure_rate=cb.failure_rate,
                    window=cb.window,
                    min_requests=cb.min_requests,
                    recovery_time=cb.recovery_time,
                )
                if cb.enabled
                else None
            ),
            storage=self.build_storage(),
            parse_workers=self.crawl.parse_workers,
            keep_pages=self.output.keep_pages,
            proxies=self.session.proxies,
            headers=self.session.headers,
            cookies=self.session.cookies,
            cookies_file=self.session.cookies_file,
            use_cookies=self.session.use_cookies,
        )

    def build_storage(
        self,
    ) -> JSONStorage | CSVStorage | SQLiteStorage | MultiStorage | None:
        storages = [
            storage_for(path, batch_size=self.output.batch_size)
            for path in self.output.files
        ]
        if not storages:
            return None
        return storages[0] if len(storages) == 1 else MultiStorage(*storages)

    def crawl_kwargs(self) -> dict:
        """Arguments of AsyncCrawler.crawl()."""
        if not self.start_urls:
            raise ConfigError("start_urls: no start address given")
        return {
            "start_urls": self.start_urls,
            "max_pages": self.crawl.max_pages,
            "same_domain_only": self.crawl.same_domain_only,
            "exclude_patterns": self.filters.exclude,
            "include_patterns": self.filters.include or None,
            "progress_interval": self.crawl.progress_interval,
            "use_sitemap": self.crawl.use_sitemap,
        }


# Output file extension -> (what it is, how to open it with batch_size).
STORAGE_FORMATS = {
    ".jsonl": (
        "JSON Lines, a page per line",
        lambda path, batch: JSONStorage(path, batch_size=batch),
    ),
    ".json": (
        "a JSON array with indents",
        lambda path, batch: JSONStorage(path, indent=2, batch_size=batch),
    ),
    ".csv": ("a CSV table", lambda path, batch: CSVStorage(path, batch_size=batch)),
    ".db": (
        "an SQLite database",
        lambda path, batch: SQLiteStorage(path, batch_size=batch),
    ),
    ".sqlite": (
        "an SQLite database",
        lambda path, batch: SQLiteStorage(path, batch_size=batch),
    ),
}


def storage_for(path: str | Path, batch_size: int = 100):
    """The storage for a file, chosen by its extension."""
    _, open_storage = _storage_format(path)
    return open_storage(path, batch_size)


def _storage_format(path: str | Path) -> tuple:
    suffix = Path(path).suffix.lower()
    if suffix not in STORAGE_FORMATS:
        known = ", ".join(STORAGE_FORMATS)
        raise ConfigError(
            f"output.files: {str(path)!r} has an unknown format {suffix!r}; "
            f"use {known}"
        )
    return STORAGE_FORMATS[suffix]


def _at_least(minimum):
    return lambda value: value >= minimum


def _more_than(minimum):
    return lambda value: value > minimum


# Ranges the types do not rule out: (setting, check, what is allowed).
# null passes wherever the type allows it (rate_limit: null = no limit).
_RULES = [
    ("crawl.max_pages", _at_least(1), "at least 1"),
    ("crawl.max_depth", _at_least(0), "0 or more"),
    ("crawl.max_concurrent", _at_least(1), "at least 1"),
    ("crawl.max_per_domain", _at_least(1), "at least 1"),
    ("crawl.progress_interval", _more_than(0), "more than 0 (null: no progress)"),
    ("crawl.parse_workers", _at_least(0), "0 or more"),
    ("politeness.rate_limit", _more_than(0), "more than 0 (null: no limit)"),
    ("politeness.min_delay", _at_least(0), "0 or more"),
    ("politeness.jitter", _at_least(0), "0 or more"),
    ("retry.max_retries", _at_least(0), "0 or more"),
    ("retry.backoff_factor", _at_least(1), "at least 1"),
    ("retry.base_delay", _at_least(0), "0 or more"),
    ("retry.max_delay", _at_least(0), "0 or more"),
    ("timeouts.total", _more_than(0), "more than 0 (null: no limit)"),
    ("timeouts.connect", _more_than(0), "more than 0 (null: no limit)"),
    ("timeouts.read", _more_than(0), "more than 0 (null: no limit)"),
    ("timeouts.growth", _at_least(1), "at least 1"),
    ("circuit_breaker.failure_rate", lambda v: 0 < v <= 1, "more than 0, at most 1"),
    ("circuit_breaker.window", _at_least(1), "at least 1"),
    ("circuit_breaker.min_requests", _at_least(1), "at least 1"),
    ("circuit_breaker.recovery_time", _at_least(0), "0 or more"),
    ("output.batch_size", _at_least(1), "at least 1"),
    ("logging.max_size_mb", _at_least(0), "0 or more (0: never rotate)"),
    ("logging.backup_count", _at_least(0), "0 or more"),
]


# --- loading -----------------------------------------------------------------------------


def load_config(path: str | Path) -> CrawlerConfig:
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"{path}: file not found")
    text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    try:
        if suffix in (".yaml", ".yml"):
            data = yaml.safe_load(text)
        elif suffix == ".json":
            data = json.loads(text) if text.strip() else {}
        else:
            raise ConfigError(f"{path}: use a .yaml, .yml or .json file")
    except (yaml.YAMLError, json.JSONDecodeError) as e:
        raise ConfigError(f"{path}: cannot read the file: {e}") from e
    if data is not None and not isinstance(data, dict):
        raise ConfigError(f"{path}: the file must hold settings as key: value")
    try:
        return CrawlerConfig.from_dict(data)
    except ConfigError as e:
        raise ConfigError(f"{path.name}: {e}") from e


def write_template(path: str | Path) -> Path:
    """A config with every setting and its default; YAML gets comments."""
    path = Path(path)
    suffix = path.suffix.lower()
    if suffix in (".yaml", ".yml"):
        text = TEMPLATE_YAML
    elif suffix == ".json":
        data = CrawlerConfig(start_urls=["https://quotes.toscrape.com/"]).to_dict()
        text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    else:
        raise ConfigError(f"{path}: use a .yaml, .yml or .json file")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


# --- checking ----------------------------------------------------------------------------


def _build(cls, data, where: str):
    """where: the section's path ("" at the top, "crawl", ...)."""
    if not isinstance(data, dict):
        raise ConfigError(
            f"{where}: must be a section of settings (key: value), not {data!r}"
        )
    hints = typing.get_type_hints(cls)
    values = {}
    for key, value in data.items():
        _check_known(cls, key, where)
        path = f"{where}.{key}" if where else str(key)
        annotation = hints[key]
        if isinstance(annotation, type) and hasattr(annotation, "__dataclass_fields__"):
            values[key] = _build(annotation, value or {}, path)
        else:
            values[key] = _check_type(value, annotation, path)
    return cls(**values)


def _check_known(cls, key, where: str) -> None:
    names = [f.name for f in fields(cls)]
    if key in names:
        return
    hint = difflib.get_close_matches(str(key), names, n=1)
    message = f"unknown setting {key!r}"
    if where:
        message = f"{where}: {message}"
    if hint:
        message += f", did you mean {hint[0]!r}?"
    else:
        message += f"; known settings: {', '.join(names)}"
    raise ConfigError(message)


def _check_type(value, annotation, path: str):
    """value if it fits annotation (int, float, str, bool, list[str], X | None)."""
    options = (
        typing.get_args(annotation)
        if isinstance(annotation, types.UnionType)
        else (annotation,)
    )
    for option in options:
        if option is type(None) and value is None:
            return None
        if option is bool and isinstance(value, bool):
            return value
        if option is int and isinstance(value, int) and not isinstance(value, bool):
            return value
        if (
            option is float
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
        ):
            return float(value)
        if option is str and isinstance(value, str):
            return value
        if typing.get_origin(option) is list and isinstance(value, list):
            if all(isinstance(item, str) for item in value):
                return list(value)
        if typing.get_origin(option) is dict and isinstance(value, dict):
            key_type, value_type = typing.get_args(option)
            return {
                _check_type(key, key_type, path): _check_type(
                    item, value_type, f"{path}.{key}"
                )
                for key, item in value.items()
            }
    raise ConfigError(f"{path}: must be {_type_name(annotation)}, not {value!r}")


def _type_name(annotation) -> str:
    names = {
        int: "a whole number",
        float: "a number",
        str: "a string",
        bool: "true or false",
    }
    if isinstance(annotation, types.UnionType):
        return " or ".join(_type_name(a) for a in typing.get_args(annotation))
    if annotation is type(None):
        return "null"
    if typing.get_origin(annotation) is list:
        return "a list of strings"
    if typing.get_origin(annotation) is dict:
        return "a section of name: value"
    return names.get(annotation, str(annotation))


# --- template ----------------------------------------------------------------------------

TEMPLATE_YAML = """\
# AsyncCrawler configuration. Every setting is optional: delete what you do
# not need, the default value shown here is used instead.
# Run:  python src/crawler/main.py --config this-file.yaml
# Command line options override this file (--max-pages 10 wins over max_pages).

# Where the crawl starts.
start_urls:
  - https://quotes.toscrape.com/

crawl:
  max_pages: 100          # stop after this many pages
  max_depth: 3            # clicks away from a start page (0: start pages only)
  max_concurrent: 10      # pages downloaded at the same time, all sites
  max_per_domain: 2       # ... and from one site
  same_domain_only: false # follow links only within the start sites
  use_sitemap: false      # also crawl the pages listed in sitemap.xml
  progress_interval: 1.0  # seconds between progress lines; null: no progress
  parse_workers: 0        # processes parsing HTML; 0: none. One parses ~300
                          # pages/s: more only pay off for big, fast crawls

politeness:
  respect_robots: false   # obey robots.txt
  rate_limit: null        # requests per second to one site; null: no limit
  min_delay: 0.0          # at least this many seconds between requests to one site
  jitter: 0.0             # plus a random 0..jitter seconds
  user_agent: "{user_agent}"
  rotate_user_agents: false
  user_agents: null       # list of User-Agents for rotation; null: built-in list

filters:                  # regular expressions, searched anywhere in a link
  include: []             # if not empty, a link must match one of them
  exclude: null           # null: skip links to files (pdf, images, archives)

retry:                    # temporary errors: 503, 429, timeouts, network
  max_retries: 3
  backoff_factor: 2.0     # pauses grow: 1, 2, 4, ... seconds
  base_delay: 1.0
  max_delay: 30.0

timeouts:                 # seconds; null: no limit
  total: 30.0
  connect: 5.0
  read: 10.0
  growth: 1.5             # each retry gets 1.5 times more time

circuit_breaker:          # pause a site that keeps failing
  enabled: false
  failure_rate: 0.5       # share of failures among the last `window` requests
  window: 10
  min_requests: 5
  recovery_time: 30.0     # seconds before a trial request

output:
  files: []               # e.g. [pages.jsonl, pages.db]; .jsonl .json .csv .db
  batch_size: 100         # pages written at once
  keep_pages: true        # false: only url/title/status in memory (big crawls)
  report_html: null       # e.g. report.html: charts and tables
  report_json: null       # e.g. stats.json: the same statistics as JSON

session:
  proxies: []             # e.g. [http://user:password@host:3128]; several: in turns
  headers: {{}}             # extra headers, e.g. {{Accept-Language: ru}}
  cookies: {{}}             # per site, e.g. {{quotes.toscrape.com: {{session: abc}}}}
  cookies_file: null      # e.g. cookies.json: keep the session between runs
  use_cookies: true       # keep the cookies sites set, like a browser

logging:                  # DEBUG, INFO, WARNING, ERROR
  level: INFO             # what goes to the log file
  console_level: WARNING  # what is printed on the screen
  file: null              # e.g. crawler.log; null: no log file
  max_size_mb: 10         # bigger file -> crawler.log.1, a new one starts; 0: never
  backup_count: 3         # old files kept: crawler.log.1 ... crawler.log.3
""".format(user_agent=DEFAULT_USER_AGENT)


# ============================================================================
# Logging
# ============================================================================


LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")


def setup_logging(settings: LoggingSettings) -> None:
    """Messages to the screen (console_level) and, if set, to a file (level).

    The file is rotated: at max_size_mb it becomes crawler.log.1 (the older
    ones move to .2, .3, ...; more than backup_count are deleted) and a new
    crawler.log starts, so a long crawl cannot fill the disk.
    """
    _check_logging(settings)
    root = logging.getLogger()
    for handler in root.handlers[:]:
        root.removeHandler(handler)
        handler.close()
    console = ConsoleHandler(sys.stderr)  # does not break the progress line
    console.setLevel(settings.console_level.upper())
    console.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    root.addHandler(console)
    levels = [console.level]
    if settings.file:
        Path(settings.file).parent.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            settings.file,
            maxBytes=int(settings.max_size_mb * 1024 * 1024),
            backupCount=settings.backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(settings.level.upper())
        file_handler.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)-7s %(name)s: %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
        )
        root.addHandler(file_handler)
        levels.append(file_handler.level)
    root.setLevel(min(levels))


def _check_logging(settings: LoggingSettings) -> None:
    for name in ("level", "console_level"):
        value = getattr(settings, name)
        if value.upper() not in LEVELS:
            raise ConfigError(
                f"logging.{name}: unknown level {value!r}; use {', '.join(LEVELS)}"
            )
    for name in ("max_size_mb", "backup_count"):
        if getattr(settings, name) < 0:
            raise ConfigError(f"logging.{name}: must be 0 or more")
