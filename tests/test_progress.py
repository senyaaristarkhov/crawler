"""Day 7, items 6 and 7: live progress and logging."""

import io
import logging

import pytest

from config import ConfigError, LoggingSettings
from config import setup_logging
from stats import ConsoleHandler, ProgressBar, format_duration


def stats(**values) -> dict:
    base = {
        "processed": 0,
        "failed": 0,
        "blocked": 0,
        "queued": 0,
        "in_progress": 0,
        "active_requests": 0,
        "max_pages": 100,
        "pages_per_sec": 0.0,
        "elapsed": 0.0,
    }
    return base | values


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class TestNumbers:
    @pytest.mark.parametrize(
        "values, total",
        [
            ({"processed": 5, "in_progress": 3, "queued": 10}, 18),  # all known work
            ({"processed": 5, "in_progress": 3, "queued": 500}, 100),  # max_pages
            ({"processed": 7, "failed": 3}, 10),  # finished early: 100%
            ({"processed": 100, "max_pages": 100, "queued": 9}, 100),
        ],
    )
    def test_total(self, values, total):
        assert ProgressBar.total(stats(**values)) == total

    def test_speed_is_recent(self):
        clock = Clock()
        bar = ProgressBar(io.StringIO(), clock=clock, speed_window=10)
        # 100 pages in the first 10 s, then 10 pages per second.
        for second in range(0, 31):
            clock.now = second
            done = 10 * second if second <= 10 else 100 + (second - 10)
            speed = bar.speed(stats(processed=done, pages_per_sec=1.0))
        assert speed == pytest.approx(1.0)

    def test_speed_at_start_is_the_average(self):
        bar = ProgressBar(io.StringIO(), clock=Clock())
        assert bar.speed(stats(processed=3, pages_per_sec=2.5)) == 2.5

    @pytest.mark.parametrize(
        "remaining, speed, eta", [(30, 2.0, 15.0), (0, 0.0, 0.0), (5, 0.0, None)]
    )
    def test_eta(self, remaining, speed, eta):
        assert ProgressBar.eta(remaining, speed) == eta

    @pytest.mark.parametrize(
        "seconds, text",
        [(None, "?"), (0, "0:00"), (7.4, "0:07"), (65, "1:05"), (3723, "1:02:03")],
    )
    def test_format_duration(self, seconds, text):
        assert format_duration(seconds) == text


class TestOutput:
    def test_line(self):
        bar = ProgressBar(io.StringIO(), width=10, clock=Clock())
        line = bar.render(
            stats(
                processed=4,
                failed=1,
                blocked=2,
                in_progress=3,
                active_requests=2,
                queued=2,
                max_pages=10,
                pages_per_sec=2.0,
                elapsed=2.5,
            )
        )
        assert line == (
            "[#####.....]  50%  5/10 pages | 2.0 pages/s | ETA 0:02 | "
            "active 3 (downloading 2) | queued 2 | errors 1 | blocked 2 | 2.5 s"
        )

    def test_final_line_has_no_eta(self):
        bar = ProgressBar(io.StringIO(), clock=Clock())
        line = bar.render(stats(processed=10, pages_per_sec=4.0), finished=True)
        assert "100%" in line and "4.0 pages/s" in line
        assert "ETA" not in line and "queued" not in line

    def test_file_gets_a_line_per_update(self):
        out = io.StringIO()
        bar = ProgressBar(out, live=False, clock=Clock())
        bar.update(stats(processed=1))
        bar.update(stats(processed=2))
        bar.finish(stats(processed=3))
        lines = out.getvalue().split("\n")
        assert len(lines) == 4 and lines[-1] == ""
        assert "\r" not in out.getvalue()

    def test_terminal_line_is_redrawn(self):
        out = io.StringIO()
        bar = ProgressBar(out, live=True, clock=Clock())
        bar.update(stats(processed=1, queued=500))
        bar.update(stats(processed=2))
        bar.finish(stats(processed=2))
        text = out.getvalue()
        assert text.count("\r") == 3 and text.count("\n") == 1
        assert text.endswith("\n")
        assert ProgressBar.active is None

    def test_long_line_is_cut_to_the_terminal(self, monkeypatch):
        monkeypatch.setattr(
            "shutil.get_terminal_size", lambda: __import__("os").terminal_size((40, 24))
        )
        out = io.StringIO()
        ProgressBar(out, live=True, clock=Clock()).update(stats(processed=1))
        assert len(out.getvalue()) == 1 + 39  # \r + 39 columns
        assert out.getvalue().endswith("…")


class TestConsoleHandler:
    def test_message_goes_above_the_bar(self):
        out = io.StringIO()
        bar = ProgressBar(out, live=True, clock=Clock())
        handler = ConsoleHandler(out)
        handler.setFormatter(logging.Formatter("%(message)s"))
        bar.update(stats(processed=1))
        line = bar._line
        handler.emit(logging.makeLogRecord({"msg": "boom"}))
        bar.finish(stats(processed=1))
        erase = "\r" + " " * len(line) + "\r"
        assert erase + "boom\n" + line in out.getvalue()

    def test_without_a_bar(self):
        out = io.StringIO()
        handler = ConsoleHandler(out)
        handler.setFormatter(logging.Formatter("%(message)s"))
        handler.emit(logging.makeLogRecord({"msg": "boom"}))
        assert out.getvalue() == "boom\n"


@pytest.fixture
def clean_logging():
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield root
    for handler in root.handlers:
        if handler not in handlers:
            handler.close()
    root.handlers[:] = handlers
    root.setLevel(level)


class TestLogging:
    def test_levels(self, tmp_path, clean_logging, capsys):
        path = tmp_path / "logs" / "crawler.log"
        setup_logging(
            LoggingSettings(level="DEBUG", console_level="ERROR", file=str(path))
        )
        log = logging.getLogger("test")
        log.debug("details")
        log.warning("careful")
        log.error("broken")
        text = path.read_text(encoding="utf-8")
        assert "DEBUG   test: details" in text and "broken" in text
        err = capsys.readouterr().err
        assert "broken" in err and "careful" not in err

    def test_rotation(self, tmp_path, clean_logging, capsys):
        path = tmp_path / "crawler.log"
        setup_logging(
            LoggingSettings(file=str(path), max_size_mb=0.001, backup_count=2)
        )  # about 1 KB
        log = logging.getLogger("test")
        for i in range(100):
            log.info("message %03d %s", i, "x" * 50)
        files = sorted(p.name for p in tmp_path.iterdir())
        assert files == ["crawler.log", "crawler.log.1", "crawler.log.2"]
        assert path.stat().st_size <= 1100
        assert "message 099" in path.read_text(encoding="utf-8")

    def test_no_rotation(self, tmp_path, clean_logging):
        path = tmp_path / "crawler.log"
        setup_logging(LoggingSettings(file=str(path), max_size_mb=0))
        for i in range(100):
            logging.getLogger("test").info("x" * 50)
        assert [p.name for p in tmp_path.iterdir()] == ["crawler.log"]

    @pytest.mark.parametrize(
        "settings, message",
        [
            (LoggingSettings(level="LOUD"), "unknown level 'LOUD'"),
            (LoggingSettings(max_size_mb=-1), "logging.max_size_mb"),
            (LoggingSettings(backup_count=-1), "logging.backup_count"),
        ],
    )
    def test_bad_settings(self, clean_logging, settings, message):
        with pytest.raises(ConfigError, match=message):
            setup_logging(settings)
