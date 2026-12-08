"""Tests for HTMLParser and AsyncCrawler.fetch_and_parse.

All tests work offline: HTML is given as strings, and the network
call in fetch_and_parse is replaced with a stub.
"""

import asyncio
import logging

import pytest
from bs4 import BeautifulSoup

from main import AsyncCrawler, HTMLParser

BASE_URL = "https://site.com/blog/post1"

RESULT_KEYS = {
    "url",
    "title",
    "text",
    "links",
    "metadata",
    "images",
    "headings",
    "tables",
    "lists",
}

VALID_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>  Test&nbsp;Page  </title>
    <meta name="Description" content="Page description">
    <meta name="keywords" content="python, crawler">
    <meta property="og:type" content="article">
    <style>body { color: red; }</style>
    <script>var hidden = "script text";</script>
</head>
<body>
    <h1>Main <b>Title</b></h1>
    <h2>Section</h2>
    <h3>Subsection</h3>
    <p>First paragraph.</p>
    <p>Second   paragraph
       on two lines.</p>
    <a href="/about">About</a>
    <a href="https://external.com/page">External</a>
    <img src="/img/cat.png" alt="A cat">
    <img src="https://cdn.com/dog.jpg">
    <table>
        <tr><th>City</th><th>Population</th></tr>
        <tr><td>Moscow</td><td>13M</td></tr>
    </table>
    <ul><li>One</li><li>Two</li></ul>
    <ol><li>First</li></ol>
</body>
</html>
"""


@pytest.fixture
def parser() -> HTMLParser:
    return HTMLParser()


def parse(parser: HTMLParser, html, url: str = BASE_URL) -> dict:
    return asyncio.run(parser.parse_html(html, url))


def soup_of(html: str) -> BeautifulSoup:
    return BeautifulSoup(html, "lxml")


# --- Valid HTML --------------------------------------------------------------


class TestValidHtml:
    def test_result_has_all_fields(self, parser):
        result = parse(parser, VALID_HTML)
        assert set(result) == RESULT_KEYS
        assert result["url"] == BASE_URL

    def test_title_is_cleaned(self, parser):
        assert parse(parser, VALID_HTML)["title"] == "Test Page"

    def test_text_contains_body_only(self, parser):
        text = parse(parser, VALID_HTML)["text"]
        assert "First paragraph." in text
        assert "Second paragraph on two lines." in text
        assert "Test Page" not in text  # <title> lives in <head>
        assert "script text" not in text
        assert "color: red" not in text

    def test_text_with_selector(self, parser):
        soup = soup_of("<div class='main'><p>Inside</p></div><p>Outside</p>")
        assert parser.extract_text(soup, ".main") == "Inside"

    def test_text_with_missing_selector_is_empty(self, parser):
        soup = soup_of("<p>Text</p>")
        assert parser.extract_text(soup, "article") == ""

    def test_metadata(self, parser):
        metadata = parse(parser, VALID_HTML)["metadata"]
        assert metadata["title"] == "Test Page"
        assert metadata["description"] == "Page description"
        assert metadata["keywords"] == "python, crawler"
        assert metadata["og:type"] == "article"

    def test_metadata_keys_exist_when_missing(self, parser):
        metadata = parser.extract_metadata(soup_of("<p>No meta</p>"))
        assert metadata == {"title": "", "description": "", "keywords": ""}

    def test_headings(self, parser):
        headings = parse(parser, VALID_HTML)["headings"]
        assert headings["h1"] == ["Main Title"]
        assert headings["h2"] == ["Section"]
        assert headings["h3"] == ["Subsection"]

    def test_images(self, parser):
        images = parse(parser, VALID_HTML)["images"]
        assert images == {
            "https://site.com/img/cat.png": "A cat",
            "https://cdn.com/dog.jpg": "",
        }

    def test_tables(self, parser):
        tables = parse(parser, VALID_HTML)["tables"]
        assert tables == [[["City", "Population"], ["Moscow", "13M"]]]

    def test_lists(self, parser):
        lists = parse(parser, VALID_HTML)["lists"]
        assert lists == {"ul": [["One", "Two"]], "ol": [["First"]]}


# --- Broken HTML -------------------------------------------------------------


class TestBrokenHtml:
    @pytest.mark.parametrize("html", [None, "", "   \n  "])
    def test_empty_input_returns_empty_result(self, parser, html):
        result = parse(parser, html)
        assert set(result) == RESULT_KEYS
        assert result["title"] == ""
        assert result["text"] == ""
        assert result["links"] == []

    def test_empty_input_logs_warning(self, parser, caplog):
        with caplog.at_level(logging.WARNING):
            parse(parser, "")
        assert "Empty or invalid HTML" in caplog.text

    def test_unclosed_tags(self, parser):
        result = parse(parser, "<title>T</title><p>One<p>Two<div>Three")
        assert result["title"] == "T"
        assert result["text"] == "One Two Three"

    def test_wrong_nesting(self, parser):
        result = parse(parser, "<p><b><i>text</b></i></p>")
        assert result["text"] == "text"

    def test_no_html_and_body_tags(self, parser):
        result = parse(parser, "<h1>Head</h1><a href='/x'>link</a>")
        assert result["headings"]["h1"] == ["Head"]
        assert result["links"] == ["https://site.com/x"]

    def test_missing_title(self, parser):
        assert parse(parser, "<p>No title</p>")["title"] == ""

    def test_not_html_does_not_crash(self, parser):
        result = parse(parser, '{"key": 1}')
        assert set(result) == RESULT_KEYS
        assert result["links"] == []

    def test_broken_attribute_gives_no_garbage_link(self, parser):
        result = parse(parser, '<a href="/x>link</a><p>after</p>')
        assert result["links"] == []

    def test_failing_step_returns_partial_result(self, parser, caplog):
        def broken(soup):
            raise ValueError("boom")

        parser.extract_headings = broken
        with caplog.at_level(logging.WARNING):
            result = parse(parser, VALID_HTML)

        assert result["headings"] == {}
        assert result["title"] == "Test Page"  # other steps still work
        assert "https://site.com/about" in result["links"]
        assert "Parsing headings failed" in caplog.text


# --- Link extraction ---------------------------------------------------------


class TestLinkExtraction:
    def test_extracts_internal_and_external_links(self, parser):
        links = parse(parser, VALID_HTML)["links"]
        assert links == [
            "https://site.com/about",
            "https://external.com/page",
        ]

    def test_internal_only(self, parser):
        soup = soup_of(VALID_HTML)
        links = parser.extract_links(soup, BASE_URL, internal_only=True)
        assert links == ["https://site.com/about"]

    def test_skips_non_page_links(self, parser):
        soup = soup_of(
            "<a href='mailto:a@b.com'>m</a>"
            "<a href='tel:123'>t</a>"
            "<a href='javascript:void(0)'>j</a>"
            "<a href='#top'>anchor</a>"
            "<a href=''>empty</a>"
            "<a>no href</a>"
        )
        assert parser.extract_links(soup, BASE_URL) == []

    def test_removes_fragments_and_duplicates(self, parser):
        soup = soup_of(
            "<a href='/page'>1</a>"
            "<a href='/page'>2</a>"
            "<a href='/page#top'>3</a>"
            "<a href='https://site.com/page#x'>4</a>"
        )
        assert parser.extract_links(soup, BASE_URL) == [
            "https://site.com/page"
        ]

    def test_keeps_order(self, parser):
        soup = soup_of("<a href='/b'>b</a><a href='/a'>a</a><a href='/c'>c</a>")
        assert parser.extract_links(soup, BASE_URL) == [
            "https://site.com/b",
            "https://site.com/a",
            "https://site.com/c",
        ]

    def test_invalid_url_is_skipped(self, parser):
        soup = soup_of("<a href='http://[::1/x'>bad</a><a href='/ok'>ok</a>")
        assert parser.extract_links(soup, BASE_URL) == ["https://site.com/ok"]

    def test_no_links(self, parser):
        assert parser.extract_links(soup_of("<p>Text</p>"), BASE_URL) == []


# --- Relative URL conversion -------------------------------------------------


class TestRelativeUrls:
    @pytest.mark.parametrize(
        ("href", "expected"),
        [
            ("/about", "https://site.com/about"),
            ("post2", "https://site.com/blog/post2"),
            ("./post3", "https://site.com/blog/post3"),
            ("../contacts", "https://site.com/contacts"),
            ("?page=2", "https://site.com/blog/post1?page=2"),
            ("//cdn.com/lib.js", "https://cdn.com/lib.js"),
            ("https://other.com/x", "https://other.com/x"),
            ("  /spaces  ", "https://site.com/spaces"),
        ],
    )
    def test_href_becomes_absolute(self, parser, href, expected):
        soup = soup_of(f"<a href='{href}'>link</a>")
        assert parser.extract_links(soup, BASE_URL) == [expected]

    def test_relative_image_src(self, parser):
        soup = soup_of("<img src='../img/a.png' alt='a'>")
        assert parser.extract_images(soup, BASE_URL) == {
            "https://site.com/img/a.png": "a"
        }

    def test_all_links_are_absolute(self, parser):
        for link in parse(parser, VALID_HTML)["links"]:
            assert link.startswith(("http://", "https://"))


# --- Integration with AsyncCrawler -------------------------------------------


class TestFetchAndParse:
    def test_returns_parsed_page(self, monkeypatch):
        crawler = AsyncCrawler()

        async def fake_fetch_url(url):
            return VALID_HTML

        monkeypatch.setattr(crawler, "fetch_url", fake_fetch_url)
        result = asyncio.run(crawler.fetch_and_parse(BASE_URL))

        assert result["url"] == BASE_URL
        assert result["title"] == "Test Page"
        assert "https://site.com/about" in result["links"]
