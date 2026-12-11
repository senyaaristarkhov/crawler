"""Day 7, item 5: command line interface."""

import asyncio
import json
import logging
import sqlite3
import threading

import pytest
import yaml
from aiohttp import web

import main as cli


@pytest.fixture(scope="module")
def site():
    """A small site on localhost: / -> /1, /2 (404), /private (robots.txt)."""
    pages = {
        "/": "<title>Home</title><a href='/1'>1</a><a href='/2'>2</a><a href='/private'>p</a>",
        "/1": "<title>One</title><p>one</p>",
        "/private": "<p>secret</p>",
    }

    async def handler(request):
        if request.path == "/robots.txt":
            return web.Response(text="User-agent: *\nDisallow: /private\n")
        if request.path in pages:
            return web.Response(text=pages[request.path], content_type="text/html")
        return web.Response(status=404)

    loop = asyncio.new_event_loop()
    started = threading.Event()
    state = {}

    async def start():
        app = web.Application()
        app.router.add_get("/{path:.*}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        server = web.TCPSite(runner, "127.0.0.1", 0)
        await server.start()
        state["runner"] = runner
        state["url"] = f"http://127.0.0.1:{server._server.sockets[0].getsockname()[1]}/"
        started.set()

    thread = threading.Thread(
        target=lambda: (loop.run_until_complete(start()), loop.run_forever()),
        daemon=True,
    )
    thread.start()
    started.wait(5)
    yield state["url"]
    asyncio.run_coroutine_threadsafe(state["runner"].cleanup(), loop).result(5)
    loop.call_soon_threadsafe(loop.stop)
    thread.join(5)


@pytest.fixture(autouse=True)
def restore_logging():
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    for handler in root.handlers:
        if handler not in handlers:
            handler.close()
    root.handlers[:] = handlers
    root.setLevel(level)


def run_cli(*args) -> int:
    return cli.main([str(arg) for arg in args])


class TestHelp:
    def test_no_arguments_prints_examples(self, capsys):
        assert run_cli() == 0
        out = capsys.readouterr().out
        assert out.startswith("Examples:")
        assert (
            "--urls https://quotes.toscrape.com --max-pages 20 --output pages.db" in out
        )
        assert "--init-config config.yaml" in out

    def test_help_lists_groups_and_examples(self, capsys):
        with pytest.raises(SystemExit) as exit_:
            run_cli("--help")
        assert exit_.value.code == 0
        out = capsys.readouterr().out
        for text in (
            "What to crawl",
            "Limits",
            "Politeness",
            "Results",
            "Examples:",
        ):
            assert text in out
        for option in (
            "--urls",
            "--max-pages",
            "--max-depth",
            "--output",
            "--config",
            "--respect-robots",
            "--rate-limit",
        ):
            assert option in out

    @pytest.mark.parametrize(
        "args, message",
        [
            (
                ["--urls", "https://a.com", "--max-pages", "zero"],
                "must be a whole number above 0",
            ),
            (
                ["--urls", "https://a.com", "--max-pages", "0"],
                "must be a whole number above 0",
            ),
            (
                ["--urls", "https://a.com", "--rate-limit", "-1"],
                "must be a number above 0",
            ),
            (["--urls", "https://a.com", "--log-level", "loud"], "invalid choice"),
        ],
    )
    def test_bad_values(self, capsys, args, message):
        with pytest.raises(SystemExit) as exit_:
            run_cli(*args)
        assert exit_.value.code == 2
        assert message in capsys.readouterr().err


class TestConfigOptions:
    def test_init_config(self, tmp_path, capsys):
        path = tmp_path / "config.yaml"
        assert run_cli("--init-config", path) == 0
        assert "start_urls:" in path.read_text(encoding="utf-8")
        assert "--config" in capsys.readouterr().out

    def test_command_line_wins_over_the_file(self, tmp_path, capsys):
        path = tmp_path / "c.yaml"
        path.write_text(
            "start_urls: [https://a.com/]\n"
            "crawl: {max_pages: 50, max_depth: 1}\n"
            "politeness: {respect_robots: true}\n",
            encoding="utf-8",
        )
        assert (
            run_cli(
                "--config",
                path,
                "--max-pages",
                5,
                "--no-respect-robots",
                "--output",
                "a.jsonl",
                "--output",
                "b.db",
                "--quiet",
                "--show-config",
            )
            == 0
        )
        shown = yaml.safe_load(capsys.readouterr().out)
        assert shown["crawl"]["max_pages"] == 5  # from the command line
        assert shown["crawl"]["max_depth"] == 1  # from the file
        assert shown["politeness"]["respect_robots"] is False
        assert shown["output"]["files"] == ["a.jsonl", "b.db"]
        assert shown["crawl"]["progress_interval"] is None

    def test_config_error(self, tmp_path, capsys):
        path = tmp_path / "c.yaml"
        path.write_text("crawl:\n  max_pgaes: 5\n", encoding="utf-8")
        assert run_cli("--config", path) == 2
        err = capsys.readouterr().err
        assert "Error in settings: c.yaml: crawl: unknown setting 'max_pgaes'" in err

    def test_no_urls(self, capsys):
        assert run_cli("--max-pages", 5) == 2
        assert "no start addresses" in capsys.readouterr().err

    def test_unknown_output_format(self, capsys):
        assert run_cli("--urls", "https://a.com", "--output", "x.xlsx") == 2
        assert "unknown format '.xlsx'" in capsys.readouterr().err


class TestBadValues:
    @pytest.mark.parametrize(
        "args, message",
        [
            (
                ["--include", "[a-"],
                "filters.include: '[a-' is not a valid regular expression",
            ),
            (["--proxy", "socks5://p:1080"], "session.proxies"),
            (["--urls", "quotes.toscrape.com"], "start_urls: 'quotes.toscrape.com'"),
        ],
    )
    def test_error_without_traceback(self, capsys, args, message):
        assert run_cli("--urls", "https://a.com/", *args, "--show-config") == 2
        err = capsys.readouterr().err
        assert err.startswith("Error in settings: ")
        assert message in err
        assert "Traceback" not in err


class TestRun:
    def test_full_run(self, site, tmp_path, capsys):
        out = tmp_path / "out"
        code = run_cli(
            "--urls",
            site,
            "--respect-robots",
            "--max-depth",
            1,
            "--quiet",
            "--output",
            out / "pages.jsonl",
            "--output",
            out / "pages.db",
            "--report",
            out / "report.html",
            "--stats",
            out / "stats.json",
            "--log-file",
            out / "crawler.log",
        )
        assert code == 0
        printed = capsys.readouterr().out
        assert (
            "3 pages processed, 2 successful, 1 failed, 1 blocked by robots.txt"
            in printed
        )
        assert "JSONStorage pages.jsonl: 2 pages saved\n" in printed
        assert "SQLiteStorage pages.db: 2 pages saved\n" in printed

        lines = (out / "pages.jsonl").read_text(encoding="utf-8").splitlines()
        assert {json.loads(line)["title"] for line in lines} == {"Home", "One"}
        with sqlite3.connect(out / "pages.db") as db:
            assert db.execute("SELECT COUNT(*) FROM pages").fetchone() == (2,)
        stats = json.loads((out / "stats.json").read_text(encoding="utf-8"))["stats"]
        assert stats["status_codes"] == {"200": 2, "404": 1}
        assert "Crawl report" in (out / "report.html").read_text(encoding="utf-8")
        log = (out / "crawler.log").read_text(encoding="utf-8")
        assert "Done " in log  # the file gets INFO, the screen only WARNING
        assert "Downloading" not in log  # DEBUG

    def test_exit_code_1_when_nothing_loaded(self, site, capsys):
        assert run_cli("--urls", site + "missing", "--quiet") == 1
        assert "0 successful" in capsys.readouterr().out

    def test_hint_without_output(self, site, capsys):
        assert run_cli("--urls", site, "--max-depth", 0, "--quiet") == 0
        assert "add --output pages.jsonl" in capsys.readouterr().out
