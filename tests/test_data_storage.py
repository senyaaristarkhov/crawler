"""Day 6: saving pages to JSON, CSV and SQLite."""

import asyncio
import csv
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import aiohttp
import pytest

import models as data_storage
from models import (
    FIELDS,
    CSVStorage,
    JSONStorage,
    MultiStorage,
    SQLiteStorage,
    StorageError,
    normalize_record,
)
from main import AsyncCrawler

T0 = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)


def record(i: int = 0, **fields) -> dict:
    data = {
        "url": f"https://a.com/{i}",
        "title": f"Page {i}",
        "text": f"text {i}",
        "links": [f"https://a.com/{i + 1}"],
        "metadata": {"description": f"page number {i}"},
        "crawled_at": T0 + timedelta(seconds=i),
        "status_code": 200,
        "content_type": "text/html",
    }
    data.update(fields)
    return data


# Values that break naive text formats.
TRICKY = record(
    1,
    title='Цитаты, "кавычки" и запятые',
    text="строка 1\nстрока 2\r\nстрока 3\t; | \\ ' 😀",
    links=["https://a.com/?q=1,2", 'https://a.com/"x"'],
    metadata={"keywords": "a,b", "вложенный": {"список": [1, 2]}},
)


def run(coro):
    return asyncio.run(coro)


async def save_all(storage, records) -> list[dict]:
    """Save, close and read back."""
    async with storage:
        await storage.save_many(records)
    return [r async for r in storage.read()]


def make_storage(kind: str, tmp_path, **options):
    if kind == "jsonl":
        return JSONStorage(tmp_path / "p.jsonl", **options)
    if kind == "json":
        return JSONStorage(tmp_path / "p.json", indent=2, **options)
    if kind == "csv":
        return CSVStorage(tmp_path / "p.csv", **options)
    return SQLiteStorage(tmp_path / "p.db", **options)


KINDS = ["jsonl", "json", "csv", "sqlite"]


@pytest.fixture
def no_sleep(monkeypatch):
    """Retry pauses take no time; the requested pauses are recorded."""
    pauses = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds):
        pauses.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(data_storage.asyncio, "sleep", fake_sleep)
    return pauses


def failing_writes(storage, *errors):
    """Make the next _write_batch calls raise the errors in turn."""
    errors = list(errors)
    real_write = storage._write_batch

    async def write(records):
        if errors:
            raise errors.pop(0)
        await real_write(records)

    storage._write_batch = write


# --- Record format -------------------------------------------------------------


class TestNormalizeRecord:
    def test_keeps_only_standard_fields(self):
        result = normalize_record({**record(), "images": {}, "depth": 2})
        assert tuple(result) == FIELDS

    def test_fills_defaults(self):
        result = normalize_record({"url": "https://a.com/"})
        assert result["title"] == result["text"] == result["content_type"] == ""
        assert result["links"] == [] and result["metadata"] == {}
        assert result["status_code"] is None
        age = datetime.now(timezone.utc) - result["crawled_at"]
        assert timedelta(0) <= age < timedelta(seconds=5)

    def test_crawled_at_becomes_utc(self):
        moscow = timezone(timedelta(hours=3))
        aware = normalize_record(
            record(crawled_at=datetime(2026, 1, 1, 15, tzinfo=moscow))
        )
        naive = normalize_record(record(crawled_at=datetime(2026, 1, 1, 12)))
        text = normalize_record(record(crawled_at="2026-01-01T12:00:00+00:00"))
        expected = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
        assert (
            aware["crawled_at"] == naive["crawled_at"] == text["crawled_at"] == expected
        )
        assert aware["crawled_at"].tzinfo == timezone.utc

    def test_copies_lists_and_dicts(self):
        data = record()
        result = normalize_record(data)
        data["links"].append("changed")
        assert "changed" not in result["links"]

    @pytest.mark.parametrize(
        "fields",
        [
            {"url": ""},
            {"url": None},
            {"links": "https://a.com/"},
            {"links": [1]},
            {"metadata": ["a"]},
            {"status_code": "200"},
            {"status_code": True},
            {"title": 5},
            {"crawled_at": 123},
        ],
    )
    def test_rejects_wrong_types(self, fields):
        with pytest.raises((TypeError, ValueError)):
            normalize_record(record(**fields))


# --- Integrity: what is read equals what was saved ---------------------------------


class TestIntegrity:
    @pytest.mark.parametrize("kind", KINDS)
    def test_round_trip(self, kind, tmp_path):
        records = [
            record(0),
            TRICKY,
            record(2, status_code=None, links=[], metadata={}),
        ]
        read = run(save_all(make_storage(kind, tmp_path, batch_size=2), records))
        assert read == [normalize_record(r) for r in records]

    @pytest.mark.parametrize("kind", KINDS)
    def test_long_text(self, kind, tmp_path):
        # longer than the csv module's 128 KB field limit
        long = record(text="слово " * 50_000)
        assert run(save_all(make_storage(kind, tmp_path), [long])) == [
            normalize_record(long)
        ]

    @pytest.mark.parametrize("kind", KINDS)
    def test_concurrent_saves(self, kind, tmp_path):
        storage = make_storage(kind, tmp_path, batch_size=7)
        records = [record(i, text="x" * 2000) for i in range(100)]

        async def scenario():
            async with storage:
                await asyncio.gather(*(storage.save(r) for r in records))
            return [r async for r in storage.read()]

        read = run(scenario())
        assert sorted(r["url"] for r in read) == sorted(r["url"] for r in records)
        assert all(r["text"] == "x" * 2000 for r in read)  # no mixed batches
        assert storage.get_stats()["saved"] == 100

    @pytest.mark.parametrize("kind", KINDS)
    def test_nothing_saved_creates_no_file(self, kind, tmp_path):
        storage = make_storage(kind, tmp_path)
        run(storage.close())
        assert list(tmp_path.iterdir()) == []


# --- Batches and buffering -----------------------------------------------------------


class TestBatches:
    def test_records_are_written_in_batches(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl", batch_size=3)

        async def scenario():
            await storage.save_many(record(i) for i in range(7))
            on_disk = len([r async for r in storage.read()])
            stats = storage.get_stats()
            await storage.close()
            return on_disk, stats

        on_disk, stats = run(scenario())
        assert on_disk == 6  # two full batches; the 7th record is buffered
        assert stats["batches"] == 2 and stats["buffered"] == 1
        assert storage.get_stats()["saved"] == 7  # close() wrote it
        assert storage.get_stats()["batches"] == 3

    def test_sqlite_writes_a_batch_in_one_executemany(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db", batch_size=5)
        calls = []

        async def scenario():
            await storage.init_db()
            real = storage._db.executemany

            async def executemany(sql, rows):
                calls.append(len(rows))
                return await real(sql, rows)

            storage._db.executemany = executemany
            await save_all(storage, [record(i) for i in range(12)])

        run(scenario())
        assert calls == [5, 5, 2]

    def test_save_after_close_fails(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl")
        run(storage.close())
        with pytest.raises(RuntimeError):
            run(storage.save(record()))

    def test_invalid_batch_size(self, tmp_path):
        with pytest.raises(ValueError):
            JSONStorage(tmp_path / "p.jsonl", batch_size=0)


# --- JSON ----------------------------------------------------------------------------


class TestJSONStorage:
    def test_json_lines_one_record_per_line(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl")
        run(save_all(storage, [record(0), TRICKY]))
        lines = storage.path.read_text(encoding="utf-8").splitlines()
        assert len(lines) == 2  # line breaks inside text are escaped
        assert json.loads(lines[1])["title"] == TRICKY["title"]

    def test_indent_gives_a_formatted_array(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.json", indent=2, batch_size=2)
        run(save_all(storage, [record(i) for i in range(5)]))
        content = storage.path.read_text(encoding="utf-8")
        data = json.loads(content)  # valid JSON
        assert [item["url"] for item in data] == [
            f"https://a.com/{i}" for i in range(5)
        ]
        assert '\n    "url": "https://a.com/0"' in content  # indented
        assert data[0]["crawled_at"] == "2026-12-10T12:00:00+00:00"

    def test_array_with_one_record(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.json", indent=0)
        run(save_all(storage, [record()]))
        assert len(json.loads(storage.path.read_text(encoding="utf-8"))) == 1

    def test_cyrillic_is_not_escaped(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl")
        run(save_all(storage, [TRICKY]))
        assert "Цитаты" in storage.path.read_text(encoding="utf-8")

    def test_negative_indent(self, tmp_path):
        with pytest.raises(ValueError):
            JSONStorage(tmp_path / "p.json", indent=-1)


# --- CSV -------------------------------------------------------------------------------


class TestCSVStorage:
    def test_header_from_first_record(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv", batch_size=1)
        run(save_all(storage, [record(0), record(1)]))
        with open(storage.path, encoding="utf-8-sig", newline="") as f:
            rows = list(csv.reader(f))
        assert rows[0] == list(FIELDS)
        assert len(rows) == 3  # one header, not one per batch
        assert storage.fieldnames == list(FIELDS)

    def test_special_characters_are_quoted(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv")
        run(save_all(storage, [TRICKY]))
        with open(storage.path, encoding="utf-8-sig", newline="") as f:
            row = next(csv.DictReader(f))
        assert row["title"] == TRICKY["title"]
        assert row["text"] == TRICKY["text"]
        assert json.loads(row["links"]) == TRICKY["links"]

    def test_nul_characters_are_removed(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv")
        read = run(save_all(storage, [record(text="a\0b")]))
        assert read[0]["text"] == "ab"

    def test_default_encoding_has_bom_for_excel(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv")
        run(save_all(storage, [TRICKY]))
        assert storage.path.read_bytes().startswith(b"\xef\xbb\xbf")

    def test_other_encoding(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv", encoding="cp1251")
        read = run(save_all(storage, [record(title="Привет")]))
        assert "Привет".encode("cp1251") in storage.path.read_bytes()
        assert read[0]["title"] == "Привет"

    def test_unencodable_characters(self, tmp_path):
        strict = CSVStorage(tmp_path / "a.csv", encoding="cp1251", write_retries=0)
        with pytest.raises(StorageError):
            run(save_all(strict, [record(title="😀")]))

        replace = CSVStorage(tmp_path / "b.csv", encoding="cp1251", errors="replace")
        assert run(save_all(replace, [record(title="😀 ок")]))[0]["title"] == "? ок"

    def test_delimiter(self, tmp_path):
        storage = CSVStorage(tmp_path / "p.csv", delimiter=";")
        read = run(save_all(storage, [TRICKY]))
        assert storage.path.read_text(encoding="utf-8-sig").startswith("url;title;")
        assert read == [normalize_record(TRICKY)]


# --- SQLite ------------------------------------------------------------------------


def sqlite_names(path, kind: str) -> set[str]:
    with sqlite3.connect(path) as db:
        rows = db.execute("SELECT name FROM sqlite_master WHERE type = ?", (kind,))
        return {name for (name,) in rows}


class TestSQLiteStorage:
    def test_init_db_creates_table_and_indexes(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db")

        async def scenario():
            await storage.init_db()
            await storage.init_db()  # a second call does nothing
            await storage.close()

        run(scenario())
        assert "pages" in sqlite_names(storage.path, "table")
        assert {
            "idx_pages_domain",
            "idx_pages_crawled_at",
            "idx_pages_status_code",
        } <= sqlite_names(storage.path, "index")

    def test_same_url_replaces_the_row(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db", batch_size=1)
        read = run(save_all(storage, [record(0), record(1), record(0, title="New")]))
        assert [r["url"] for r in read] == ["https://a.com/0", "https://a.com/1"]
        assert read[0]["title"] == "New"  # updated, keeps its place (id)

    def test_domain_column_and_query(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db")
        records = [record(0), record(1, url="https://b.com/x"), record(2)]
        run(save_all(storage, records))
        rows = run(
            storage.query(
                "SELECT domain, COUNT(*) AS n FROM pages GROUP BY domain ORDER BY domain"
            )
        )
        assert rows == [{"domain": "a.com", "n": 2}, {"domain": "b.com", "n": 1}]

    def test_query_uses_the_domain_index(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db")
        run(save_all(storage, [record()]))
        plan = run(
            storage.query(
                "EXPLAIN QUERY PLAN SELECT * FROM pages WHERE domain = ?", ("a.com",)
            )
        )
        assert "idx_pages_domain" in plan[0]["detail"]


# --- Write errors -----------------------------------------------------------------


class TestWriteErrors:
    def test_disk_error_is_retried(self, tmp_path, no_sleep):
        storage = JSONStorage(tmp_path / "p.jsonl", retry_delay=0.5)
        failing_writes(storage, PermissionError("locked"), OSError("disk"))
        read = run(save_all(storage, [record(0), record(1)]))
        assert len(read) == 2
        assert no_sleep == [0.5, 1.0]  # growing pauses
        stats = storage.get_stats()
        assert stats["saved"] == 2 and stats["failed"] == 0
        assert stats["write_errors"] == 2

    def test_batch_is_dropped_after_retries(self, tmp_path, no_sleep):
        storage = JSONStorage(tmp_path / "p.jsonl", batch_size=2, write_retries=2)
        failing_writes(storage, *[OSError("disk full")] * 3)

        async def scenario():
            with pytest.raises(StorageError) as error:
                await storage.save_many([record(0), record(1)])
            assert error.value.records == 2
            # the storage still works: the next batch is written
            await storage.save_many([record(2), record(3)])
            await storage.close()
            return [r async for r in storage.read()]

        read = run(scenario())
        assert [r["url"] for r in read] == ["https://a.com/2", "https://a.com/3"]
        assert len(no_sleep) == 2
        stats = storage.get_stats()
        assert stats["failed"] == 2 and stats["saved"] == 2
        assert stats["write_errors"] == 3

    def test_bug_is_not_retried(self, tmp_path, no_sleep):
        storage = JSONStorage(tmp_path / "p.jsonl")
        failing_writes(storage, TypeError("bug"))
        with pytest.raises(StorageError):
            run(save_all(storage, [record()]))
        assert no_sleep == []
        assert storage.get_stats()["failed"] == 1

    def test_invalid_record_is_counted(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl")
        with pytest.raises(StorageError):
            run(storage.save(record(links="not a list")))
        assert storage.get_stats()["failed"] == 1

    def test_errors_are_logged(self, tmp_path, no_sleep, caplog):
        storage = JSONStorage(tmp_path / "p.jsonl", write_retries=1)
        failing_writes(storage, OSError("disk full"), OSError("disk full"))
        with caplog.at_level("WARNING", logger="models"):
            with pytest.raises(StorageError):
                run(save_all(storage, [record()]))
        messages = [r.getMessage() for r in caplog.records]
        assert any("failed (attempt 1)" in m and "retry 1/1" in m for m in messages)
        assert any("1 record(s) lost after 2 attempt(s)" in m for m in messages)

    def test_locked_database_is_retried(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db", retry_delay=0.05)

        async def scenario():
            await storage.init_db()
            await storage._db.execute("PRAGMA busy_timeout = 0")  # fail at once
            other = sqlite3.connect(storage.path, check_same_thread=False)
            other.execute("BEGIN EXCLUSIVE")  # another program holds the db
            asyncio.get_running_loop().call_later(0.1, other.commit)
            try:
                return await save_all(storage, [record()])
            finally:
                other.close()

        assert len(run(scenario())) == 1
        assert storage.get_stats()["write_errors"] >= 1

    def test_cancelled_flush_keeps_the_records(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.jsonl", batch_size=10)

        async def slow_write(records):
            await asyncio.sleep(10)

        storage._write_batch = slow_write

        async def scenario():
            await storage.save(record())
            task = asyncio.create_task(storage.flush())
            await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        run(scenario())
        assert storage.get_stats()["buffered"] == 1
        assert storage.get_stats()["failed"] == 0


# --- MultiStorage ------------------------------------------------------------------


class TestMultiStorage:
    def test_saves_to_every_storage(self, tmp_path):
        storages = [make_storage(kind, tmp_path) for kind in KINDS]
        multi = MultiStorage(*storages)

        async def scenario():
            await multi.save(record(0))
            await multi.save(TRICKY)
            await multi.close()
            return [[r async for r in s.read()] for s in storages]

        results = run(scenario())
        assert all(result == results[0] for result in results)
        assert len(results[0]) == 2
        assert len(multi.get_stats()) == 4

    def test_one_failing_storage_does_not_stop_the_others(self, tmp_path, no_sleep):
        broken = JSONStorage(tmp_path / "broken.jsonl", batch_size=1, write_retries=0)
        failing_writes(broken, OSError("disk"))
        good = JSONStorage(tmp_path / "good.jsonl", batch_size=1)
        multi = MultiStorage(broken, good)
        with pytest.raises(StorageError):
            run(multi.save(record()))
        assert good.get_stats()["saved"] == 1

    def test_needs_a_storage(self):
        with pytest.raises(ValueError):
            MultiStorage()


# --- AsyncCrawler integration -------------------------------------------------------


SITE = {
    "https://s.com/": "<title>Home</title><a href='/1'>1</a><a href='/2'>2</a>",
    "https://s.com/1": "<title>One</title><p>first</p>",
    "https://s.com/2": "<title>Two</title><p>second</p>",
}


def crawl_with(storage, site=SITE) -> AsyncCrawler:
    crawler = AsyncCrawler(max_concurrent=3, storage=storage)

    async def fake_fetch_url(url, user_agent=None, timeout=None):
        await asyncio.sleep(0)
        if url not in site:
            raise aiohttp.ClientResponseError(None, (), status=404)
        return site[url], 200, "text/html"

    crawler.fetch_url = fake_fetch_url
    return crawler


class TestCrawlerStorage:
    def test_every_page_is_saved(self, tmp_path):
        storage = SQLiteStorage(tmp_path / "p.db", batch_size=100)
        crawler = crawl_with(storage)

        async def scenario():
            await crawler.crawl(["https://s.com/"], progress_interval=None)
            # crawl() flushed the last batch; close() was not called yet
            saved = [r async for r in storage.read()]
            await crawler.close()
            return saved

        saved = {r["url"]: r for r in run(scenario())}
        assert set(saved) == set(SITE)
        page = saved["https://s.com/1"]
        assert page["title"] == "One"
        assert page["status_code"] == 200
        assert page["content_type"] == "text/html"
        assert (
            page["crawled_at"]
            == crawler.processed_urls["https://s.com/1"]["crawled_at"]
        )

    def test_crawl_goes_on_when_saving_fails(self, tmp_path, no_sleep):
        storage = JSONStorage(tmp_path / "p.jsonl", batch_size=1, write_retries=0)
        failing_writes(storage, *[OSError("disk full")] * 10)
        crawler = crawl_with(storage)

        async def scenario():
            try:
                return await crawler.crawl(["https://s.com/"], progress_interval=None)
            finally:
                await crawler.close()

        results = run(scenario())
        assert set(results) == set(SITE)  # every page processed
        (stats,) = crawler.get_crawl_stats()["storage"].values()  # {file: stats}
        assert stats["failed"] == 3 and stats["saved"] == 0

    def test_close_closes_the_storage(self, tmp_path):
        storage = JSONStorage(tmp_path / "p.json", indent=2)
        crawler = crawl_with(storage)

        async def scenario():
            await crawler.crawl(["https://s.com/"], progress_interval=None)
            await crawler.close()

        run(scenario())
        assert len(json.loads(storage.path.read_text(encoding="utf-8"))) == 3

    def test_without_storage(self):
        crawler = crawl_with(None)
        results = run(crawler.crawl(["https://s.com/"], progress_interval=None))
        assert len(results) == 3
        assert crawler.get_crawl_stats()["storage"] is None


class TestSQLiteRetryRule:
    @pytest.mark.parametrize(
        "message, retried",
        [
            ("database is locked", True),
            ("database table is locked", True),
            ("disk I/O error", True),
            ("database or disk is full", True),
            ("no such column: foo", False),
            ('near "SELEC": syntax error', False),
        ],
    )
    def test_only_temporary_errors_are_retried(self, tmp_path, message, retried):
        storage = SQLiteStorage(tmp_path / "p.db")
        assert storage._is_retryable(sqlite3.OperationalError(message)) is retried

    def test_sql_bug_fails_at_once(self, tmp_path, no_sleep):
        storage = SQLiteStorage(tmp_path / "p.db")
        failing_writes(storage, sqlite3.OperationalError("no such column: foo"))
        with pytest.raises(StorageError):
            run(save_all(storage, [record()]))
        assert no_sleep == []
        assert storage.get_stats()["write_errors"] == 1
