"""Data of the crawler: error types and storages for crawled pages.

Errors    CrawlerError and its subclasses, classify_error()
Storages  JSONStorage, CSVStorage, SQLiteStorage, MultiStorage
"""

import asyncio
import csv
import io
import json
import logging
import sqlite3
import textwrap
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import aiofiles
import aiohttp
import aiosqlite

# ============================================================================
# Errors
#
# Crawler error types and classification of raw exceptions.
#
# CrawlerError
# ├── TransientError      temporary: 408, 502, 503, 504 -> retry
# │   ├── RateLimitError  429 Too Many Requests -> retry with longer pauses
# │   ├── ServerError     500 Internal Server Error -> retry a few times
# │   └── RequestTimeoutError  asyncio.TimeoutError and aiohttp timeouts
# ├── PermanentError      401, 403, 404 and other 4xx -> do not retry
# ├── NetworkError        connection refused, DNS, dropped connection
# └── ParseError          the page cannot be decoded or parsed
# ============================================================================


class CrawlerError(Exception):
    """Base class: an error while downloading or parsing a page."""

    def __init__(
        self,
        message: str = "",
        url: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ):
        super().__init__(message)
        self.url = url
        self.status = status  # HTTP status, if the error is an HTTP answer
        self.retry_after = retry_after  # seconds from the Retry-After header


class TransientError(CrawlerError):
    """Temporary error: the same request may succeed later."""


class RateLimitError(TransientError):
    """HTTP 429: we are sending requests too fast."""


class ServerError(TransientError):
    """HTTP 500: the server failed; worth only a few retries."""


class RequestTimeoutError(TransientError):
    """No answer in time: connect, read or total timeout."""


class PermanentError(CrawlerError):
    """The request is wrong or forbidden: retrying will not help."""


class NetworkError(CrawlerError):
    """The server could not be reached: refused, DNS failure, dropped."""


class ParseError(CrawlerError):
    """The response cannot be decoded or parsed."""


# How each HTTP error status is handled (see RetryStrategy.DEFAULT_POLICIES
# for how many retries and how long pauses each type gets).
STATUS_ERRORS: dict[int, type[CrawlerError]] = {
    401: PermanentError,  # Unauthorized: we have no login
    403: PermanentError,  # Forbidden
    404: PermanentError,  # Not Found
    410: PermanentError,  # Gone
    408: TransientError,  # Request Timeout
    429: RateLimitError,  # Too Many Requests
    500: ServerError,  # Internal Server Error
    502: TransientError,  # Bad Gateway
    503: TransientError,  # Service Unavailable
    504: TransientError,  # Gateway Timeout
}


def error_for_status(
    status: int,
    url: str | None = None,
    retry_after: float | None = None,
) -> CrawlerError:
    """Error object for an HTTP error status."""
    # Statuses not in the table: other 5xx are temporary, other 4xx are not.
    default = TransientError if status >= 500 else PermanentError
    error_type = STATUS_ERRORS.get(status, default)
    return error_type(f"HTTP {status}", url=url, status=status, retry_after=retry_after)


def classify_error(error: BaseException, url: str | None = None):
    """Turn a raw exception into a CrawlerError subclass.

    Returns None for errors that are not about downloading or parsing
    (ValueError, KeyError, ...): they are most likely bugs and should not
    be retried or hidden. The caller should raise the result
    `from error` to keep the original exception as __cause__.
    """
    if isinstance(error, CrawlerError):
        if error.url is None:
            error.url = url
        return error
    if isinstance(error, aiohttp.ClientResponseError):
        return error_for_status(error.status, url, _retry_after(error.headers))
    # Before ClientConnectionError: aiohttp's ServerTimeoutError and
    # ConnectionTimeoutError are both connection errors and TimeoutError.
    if isinstance(error, TimeoutError):
        return RequestTimeoutError(describe_error(error), url=url)
    if isinstance(error, aiohttp.InvalidURL):
        return PermanentError(describe_error(error), url=url)
    if isinstance(
        error,
        (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, ConnectionError),
    ):
        return NetworkError(describe_error(error), url=url)
    if isinstance(error, UnicodeError):
        return ParseError(describe_error(error), url=url)
    return None


def describe_error(error: BaseException) -> str:
    """Short text for logs and reports: "HTTP 404", "ValueError: bad"."""
    if isinstance(error, CrawlerError):
        return str(error)
    name = type(error).__name__
    message = str(error)
    return f"{name}: {message}" if message else name


def _retry_after(headers) -> float | None:
    """Seconds from a Retry-After header; the HTTP-date form is ignored."""
    value = (headers or {}).get("Retry-After", "").strip()
    return float(value) if value.isdigit() else None


# ============================================================================
# Storages
#
# Saving crawled pages: JSON / JSON Lines, CSV and SQLite (day 6).
#
# Every storage works the same way:
#
#     storage = JSONStorage("data/pages.jsonl")
#     await storage.save(page)      # goes to a buffer
#     ...
#     await storage.close()         # writes the rest, closes the file
#
#     async for record in storage.read():   # reading back
#         ...
#
# Records are normalized to one format (see normalize_record) before they
# are buffered, so every storage writes the same fields.
# ============================================================================


logger = logging.getLogger(__name__)

# The standard record. Other keys of the input dict are dropped.
FIELDS = (
    "url",
    "title",
    "text",
    "links",
    "metadata",
    "crawled_at",
    "status_code",
    "content_type",
)


# --- Record format ---


def normalize_record(data: Mapping) -> dict:
    """Bring a page dict to the standard format.

    url is required. Missing title/text/content_type become "", links [],
    metadata {}, status_code None, crawled_at the current time. crawled_at
    may be a datetime or an ISO string; it is stored as an aware datetime in
    UTC (a naive one is taken as UTC). Wrong types raise TypeError, so a bad
    record fails in save() and not later in the middle of a batch.
    """
    url = data.get("url")
    if not isinstance(url, str) or not url:
        raise ValueError(f"record needs a non-empty url, got {url!r}")

    links = data.get("links") or []
    if isinstance(links, (str, bytes)) or not all(isinstance(l, str) for l in links):
        raise TypeError(f"links must be a list of str ({url})")

    metadata = data.get("metadata") or {}
    if not isinstance(metadata, Mapping):
        raise TypeError(f"metadata must be a dict ({url})")

    status_code = data.get("status_code")
    if status_code is not None and (
        isinstance(status_code, bool) or not isinstance(status_code, int)
    ):
        raise TypeError(f"status_code must be an int or None ({url})")

    return {
        "url": url,
        "title": _text_field(data, "title", url),
        "text": _text_field(data, "text", url),
        "links": list(links),
        "metadata": dict(metadata),
        "crawled_at": _to_utc(data.get("crawled_at")),
        "status_code": status_code,
        "content_type": _text_field(data, "content_type", url),
    }


def _text_field(data: Mapping, name: str, url: str) -> str:
    value = data.get(name)
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str ({url})")
    return value


def _to_utc(value) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise TypeError(f"crawled_at must be a datetime or ISO string, got {value!r}")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _to_json(record: dict) -> dict:
    """A record as plain JSON types: crawled_at becomes an ISO string."""
    return {**record, "crawled_at": record["crawled_at"].isoformat()}


def _to_flat(record: dict) -> dict:
    """A record for a table (CSV, SQLite): every value is a scalar.

    links and metadata have no table type, they are stored as JSON text.
    """
    return {
        **_to_json(record),
        "links": json.dumps(record["links"], ensure_ascii=False),
        "metadata": json.dumps(record["metadata"], ensure_ascii=False),
    }


def _from_flat(row: Mapping) -> dict:
    """The reverse of _to_flat. CSV gives every value as a str."""
    status = row["status_code"]
    return normalize_record(
        {
            **row,
            "links": json.loads(row["links"] or "[]"),
            "metadata": json.loads(row["metadata"] or "{}"),
            "status_code": int(status) if status not in (None, "") else None,
        }
    )


# --- Base class ---


class StorageError(Exception):
    """Records could not be saved. Raised after the retries, if any.

    records: how many records were lost.
    """

    def __init__(self, message: str, records: int):
        super().__init__(message)
        self.records = records


class DataStorage(ABC):
    """Base class: buffering, batches, retries and the open/close lifecycle.

    save() normalizes a record and appends it to a buffer in memory. When
    batch_size records are collected they are written with one
    _write_batch() call: one file write or one transaction instead of one
    per page. flush() writes whatever is in the buffer, close() flushes and
    releases the file or connection.

    The file / connection is opened on the first write, so nothing is
    created if nothing is saved. Workers call save() concurrently; a lock
    makes batches go to the file one at a time.

    Write errors: errors of the disk or the database (a file locked by
    another program, a full disk, "database is locked"; see _is_retryable)
    are retried write_retries times with growing pauses (retry_delay, x2,
    x4, ...). Other errors mean a bug, not bad luck, and are not retried. When
    a batch cannot be written it is dropped, counted in `failed`, logged,
    and StorageError is raised: the caller decides whether to go on. The
    storage itself stays usable, the next batch is tried again.

    Subclasses implement _open, _write_batch, _close and read.
    """

    def __init__(
        self,
        batch_size: int = 100,
        write_retries: int = 3,
        retry_delay: float = 0.5,
    ):
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if write_retries < 0:
            raise ValueError("write_retries must be non-negative")
        if retry_delay < 0:
            raise ValueError("retry_delay must be non-negative")
        self.batch_size = batch_size
        self.write_retries = write_retries
        self.retry_delay = retry_delay
        self.saved = 0  # records written
        self.failed = 0  # records lost: invalid or not written after retries
        self.batches = 0  # batches written
        self.write_errors = 0  # failed write attempts, retried ones too
        self._buffer: list[dict] = []
        self._lock = asyncio.Lock()
        self._closed = False

    def get_stats(self) -> dict:
        return {
            "saved": self.saved,
            "failed": self.failed,
            "batches": self.batches,
            "write_errors": self.write_errors,
            "buffered": len(self._buffer),
        }

    async def save(self, data: Mapping) -> None:
        if self._closed:
            raise RuntimeError(f"{type(self).__name__} is closed")
        try:
            record = normalize_record(data)
        except (TypeError, ValueError) as e:
            self.failed += 1
            logger.error("%s: invalid record, not saved: %s", self._name, e)
            raise StorageError(f"invalid record: {e}", records=1) from e
        self._buffer.append(record)
        if len(self._buffer) >= self.batch_size:
            await self.flush()

    async def save_many(self, items: Iterable[Mapping]) -> None:
        for item in items:
            await self.save(item)

    async def flush(self) -> None:
        async with self._lock:
            if not self._buffer:
                return
            # Records saved while this batch is being written go to a new
            # buffer and wait for the next flush.
            batch, self._buffer = self._buffer, []
            try:
                await self._write_with_retries(batch)
            except asyncio.CancelledError:
                self._buffer[:0] = batch  # cancelled, not failed: keep them
                raise

    async def _write_with_retries(self, batch: list[dict]) -> None:
        for attempt in range(1, self.write_retries + 2):
            try:
                await self._open()
                await self._write_batch(batch)
            except Exception as e:
                self.write_errors += 1
                if not self._is_retryable(e) or attempt > self.write_retries:
                    raise self._lost(batch, e, attempt) from e
                delay = self.retry_delay * 2 ** (attempt - 1)
                logger.warning(
                    "%s: writing %d record(s) failed (attempt %d): %s"
                    " -> retry %d/%d in %.1f s",
                    self._name,
                    len(batch),
                    attempt,
                    describe_error(e),
                    attempt,
                    self.write_retries,
                    delay,
                )
                await asyncio.sleep(delay)
            else:
                self.saved += len(batch)
                self.batches += 1
                logger.log(
                    logging.INFO if attempt > 1 else logging.DEBUG,
                    "%s: wrote %d record(s) (attempt %d)",
                    self._name,
                    len(batch),
                    attempt,
                )
                return

    def _is_retryable(self, error: Exception) -> bool:
        """Disk errors may pass: a file locked by another program, a full
        disk. Anything else is a bug and would fail again."""
        return isinstance(error, OSError)

    def _lost(self, batch: list[dict], error: Exception, attempts: int) -> StorageError:
        """Count and log a dropped batch; return the error to raise."""
        self.failed += len(batch)
        logger.error(
            "%s: %d record(s) lost after %d attempt(s): %s (first: %s)",
            self._name,
            len(batch),
            attempts,
            describe_error(error),
            batch[0]["url"],
        )
        return StorageError(
            f"{len(batch)} record(s) not written: {describe_error(error)}",
            records=len(batch),
        )

    @property
    def _name(self) -> str:
        path = getattr(self, "path", None)
        return f"{type(self).__name__}({path})" if path else type(self).__name__

    async def close(self) -> None:
        if self._closed:
            return
        try:
            await self.flush()
        finally:
            self._closed = True
            async with self._lock:
                await self._close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc_info):
        await self.close()

    @abstractmethod
    async def _open(self) -> None:
        """Open the file / connection. Called before every batch: must do
        nothing if it is already open."""

    @abstractmethod
    async def _write_batch(self, records: list[dict]) -> None:
        """Write normalized records."""

    @abstractmethod
    async def _close(self) -> None:
        """Release the file / connection; must work if it was never opened."""

    @abstractmethod
    def read(self) -> AsyncIterator[dict]:
        """Saved records, normalized (crawled_at is a datetime again).

        Reads what is on disk: records still in the buffer are not there
        yet, call flush() or close() first.
        """


# --- JSON ---


class JSONStorage(DataStorage):
    """JSON Lines by default, a formatted JSON array with indent.

    indent=None: one record per line (JSON Lines). Appending is cheap, the
    file can be read record by record, and a crash loses at most the last
    line. This is the format for large crawls.

    indent=2 (or any int): a JSON array with indentation, for reading by a
    person. It is still written in parts: "[" when the file is opened, each
    record after a comma, "]" in close(). Until close() the file is not
    valid JSON, and read() has to load it whole.
    """

    def __init__(
        self,
        path: str | Path,
        indent: int | None = None,
        **options,
    ):
        """options: batch_size, write_retries, retry_delay (see DataStorage)."""
        super().__init__(**options)
        if indent is not None and indent < 0:
            raise ValueError("indent must be None or a non-negative int")
        self.path = Path(path)
        self.indent = indent
        self._file = None
        self._empty = True  # no record in the array yet

    @property
    def lines(self) -> bool:
        return self.indent is None

    async def _open(self) -> None:
        if self._file is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # JSON is always UTF-8 (RFC 8259), so there is no encoding option.
        self._file = await aiofiles.open(self.path, "w", encoding="utf-8")
        if not self.lines:
            await self._file.write("[")

    async def _write_batch(self, records: list[dict]) -> None:
        # Turning pages into text is CPU work; a thread does it, so the
        # event loop keeps downloading meanwhile.
        chunk = await asyncio.to_thread(self._encode, records, self._empty)
        await self._file.write(chunk)
        # The batch reaches the OS, not only Python's buffer. If this fails
        # after write() succeeded, a retry writes the batch twice: a known
        # limit of retrying a file write.
        await self._file.flush()
        self._empty = False

    def _encode(self, records: list[dict], first_in_file: bool) -> str:
        parts = []
        for record in records:
            text = json.dumps(_to_json(record), ensure_ascii=False, indent=self.indent)
            if self.lines:
                parts.append(text + "\n")
            else:
                separator = "\n" if first_in_file and not parts else ",\n"
                parts.append(separator + textwrap.indent(text, " " * self.indent))
        return "".join(parts)

    async def _close(self) -> None:
        if self._file is None:
            return
        try:
            if not self.lines:
                await self._file.write("]\n" if self._empty else "\n]\n")
        finally:
            await self._file.close()
            self._file = None

    async def read(self) -> AsyncIterator[dict]:
        async with aiofiles.open(self.path, encoding="utf-8") as f:
            if self.lines:
                async for line in f:
                    if line.strip():
                        yield normalize_record(json.loads(line))
            else:
                for item in json.loads(await f.read()):
                    yield normalize_record(item)


# --- CSV ---


class CSVStorage(DataStorage):
    """CSV with a header row taken from the first record.

    encoding: "utf-8-sig" by default, UTF-8 with a BOM, so Excel shows
    Cyrillic correctly. With a narrow encoding such as "cp1251",
    errors="replace" writes "?" for characters it cannot encode instead of
    failing.

    Commas, quotes and line breaks inside values are quoted by the csv
    module; NUL characters, which some programs cannot read, are removed.
    links and metadata are written as JSON text.
    """

    def __init__(
        self,
        path: str | Path,
        encoding: str = "utf-8-sig",
        errors: str = "strict",
        delimiter: str = ",",
        **options,
    ):
        """options: batch_size, write_retries, retry_delay (see DataStorage)."""
        super().__init__(**options)
        self.path = Path(path)
        self.encoding = encoding
        self.errors = errors
        self.delimiter = delimiter
        self.fieldnames: list[str] | None = None  # set from the first record
        self._file = None

    async def _open(self) -> None:
        if self._file is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # newline="": the csv module writes line endings itself
        self._file = await aiofiles.open(
            self.path, "w", encoding=self.encoding, errors=self.errors, newline=""
        )

    async def _write_batch(self, records: list[dict]) -> None:
        write_header = self.fieldnames is None
        fieldnames = self.fieldnames or list(records[0])
        chunk = await asyncio.to_thread(self._encode, records, fieldnames, write_header)
        await self._file.write(chunk)
        await self._file.flush()
        self.fieldnames = fieldnames

    def _encode(self, records: list[dict], fieldnames: list[str], header: bool) -> str:
        # csv writes to a text stream synchronously: the batch is built in
        # memory (in a thread) and handed to aiofiles in one write.
        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=fieldnames, delimiter=self.delimiter)
        if header:
            writer.writeheader()
        writer.writerows(self._row(record) for record in records)
        return buffer.getvalue()

    @staticmethod
    def _row(record: dict) -> dict:
        return {
            key: value.replace("\0", "") if isinstance(value, str) else value
            for key, value in _to_flat(record).items()
        }

    async def _close(self) -> None:
        if self._file is not None:
            await self._file.close()
            self._file = None

    async def read(self) -> AsyncIterator[dict]:
        # A quoted value may contain line breaks, so the file cannot be
        # split into lines before parsing: it is read whole.
        async with aiofiles.open(
            self.path, encoding=self.encoding, errors=self.errors, newline=""
        ) as f:
            content = await f.read()
        csv.field_size_limit(2**31 - 1)  # page text is longer than the 128 KB default
        for row in csv.DictReader(
            io.StringIO(content, newline=""), delimiter=self.delimiter
        ):
            yield _from_flat(row)


# --- SQLite ---

_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS pages (
    id           INTEGER PRIMARY KEY,
    url          TEXT NOT NULL UNIQUE,
    domain       TEXT NOT NULL,
    title        TEXT NOT NULL,
    text         TEXT NOT NULL,
    links        TEXT NOT NULL,  -- JSON list
    metadata     TEXT NOT NULL,  -- JSON object
    crawled_at   TEXT NOT NULL,  -- ISO 8601 in UTC: sorts as text
    status_code  INTEGER,
    content_type TEXT NOT NULL
)
"""

# url is indexed by UNIQUE already.
_CREATE_INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_pages_domain ON pages (domain)",
    "CREATE INDEX IF NOT EXISTS idx_pages_crawled_at ON pages (crawled_at)",
    "CREATE INDEX IF NOT EXISTS idx_pages_status_code ON pages (status_code)",
)

_COLUMNS = ("domain", *FIELDS)

# A page crawled again replaces its old row but keeps its id.
_INSERT = """
INSERT INTO pages ({columns}) VALUES ({values})
ON CONFLICT (url) DO UPDATE SET {updates}
""".format(
    columns=", ".join(_COLUMNS),
    values=", ".join(f":{c}" for c in _COLUMNS),
    updates=", ".join(f"{c} = excluded.{c}" for c in _COLUMNS if c != "url"),
)


class SQLiteStorage(DataStorage):
    """SQLite through aiosqlite: a batch is one executemany in one transaction.

    init_db() creates the table and indexes; save() calls it on the first
    write, it can also be called directly. The domain column is filled from
    the url, so pages of one site can be found by index.
    """

    def __init__(self, path: str | Path, **options):
        """options: batch_size, write_retries, retry_delay (see DataStorage)."""
        super().__init__(**options)
        self.path = Path(path)
        self._db: aiosqlite.Connection | None = None

    async def init_db(self) -> None:
        if self._db is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = await aiosqlite.connect(self.path)
        try:
            # WAL: readers do not wait for the writer and the other way round
            await db.execute("PRAGMA journal_mode=WAL")
            await db.execute(_CREATE_TABLE)
            for statement in _CREATE_INDEXES:
                await db.execute(statement)
            await db.commit()
        except BaseException:
            await db.close()
            raise
        self._db = db

    async def _open(self) -> None:
        await self.init_db()

    async def _write_batch(self, records: list[dict]) -> None:
        # Only links and metadata are serialized here, the page text is
        # passed as is: too little work to be worth a thread.
        rows = [
            {**_to_flat(record), "domain": urlparse(record["url"]).netloc}
            for record in records
        ]
        try:
            await self._db.executemany(_INSERT, rows)
            await self._db.commit()
        except Exception:
            await self._db.rollback()
            raise

    # OperationalError is also "no such column" or "syntax error": only
    # these messages (locked / busy database, disk problems) may pass.
    _RETRY_MESSAGES = ("locked", "busy", "disk")

    def _is_retryable(self, error: Exception) -> bool:
        if isinstance(error, sqlite3.OperationalError):
            message = str(error).lower()
            return any(word in message for word in self._RETRY_MESSAGES)
        return super()._is_retryable(error)

    async def _close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    async def read(self) -> AsyncIterator[dict]:
        # A separate connection: works whether this storage is open or not.
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            query = f"SELECT {', '.join(FIELDS)} FROM pages ORDER BY id"
            async with db.execute(query) as cursor:
                async for row in cursor:
                    yield _from_flat(dict(row))

    async def query(self, sql: str, params: Sequence | Mapping = ()) -> list[dict]:
        """Run a SELECT on the saved pages; rows as dicts.

        Like read(), it uses its own connection and sees committed batches.
        """
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            async with db.execute(sql, params) as cursor:
                return [dict(row) async for row in cursor]


# --- Several formats at once ---


class MultiStorage:
    """Saves every record to several storages, e.g. JSON, CSV and SQLite.

    Has the same save / flush / close / get_stats as DataStorage, so it can
    be passed to AsyncCrawler(storage=...). The storages work in parallel
    and independently: if one fails, the others still get the record; the
    first StorageError is raised after all of them are done.
    """

    def __init__(self, *storages: DataStorage):
        if not storages:
            raise ValueError("MultiStorage needs at least one storage")
        self.storages = storages

    async def save(self, data: Mapping) -> None:
        await self._each(lambda storage: storage.save(data))

    async def flush(self) -> None:
        await self._each(lambda storage: storage.flush())

    async def close(self) -> None:
        await self._each(lambda storage: storage.close())

    def get_stats(self) -> dict:
        return {storage_name(storage): storage.get_stats() for storage in self.storages}

    async def _each(self, call) -> None:
        results = await asyncio.gather(
            *(call(storage) for storage in self.storages), return_exceptions=True
        )
        for result in results:
            if isinstance(result, BaseException):
                raise result


def storage_name(storage: DataStorage) -> str:
    """A short name for reports: "JSONStorage pages.jsonl"."""
    return f"{type(storage).__name__} {storage.path.name}"


def storage_stats(storage: DataStorage | MultiStorage | None) -> dict | None:
    """{name: saved, failed, batches, ...} for one storage or several."""
    if storage is None:
        return None
    if isinstance(storage, MultiStorage):
        return storage.get_stats()
    return {storage_name(storage): storage.get_stats()}
