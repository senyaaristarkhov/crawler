"""Day 7, item 4: configuration file."""

import json

import pytest
import yaml

from utils import CircuitBreaker
from config import (
    TEMPLATE_YAML,
    ConfigError,
    CrawlerConfig,
    load_config,
    storage_for,
    write_template,
)
from main import AdvancedCrawler
from models import CSVStorage, JSONStorage, MultiStorage, SQLiteStorage


def write(tmp_path, name: str, text: str):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


YAML_CONFIG = """
# comments are allowed
start_urls:
  - https://a.com/
crawl:
  max_pages: 20
  same_domain_only: true
politeness:
  respect_robots: true
  rate_limit: 2          # an int where a float is expected is fine
filters:
  exclude: ['\\.pdf$', /login]
output:
  files: [pages.jsonl]
"""


class TestLoading:
    def test_yaml(self, tmp_path):
        config = load_config(write(tmp_path, "c.yaml", YAML_CONFIG))
        assert config.start_urls == ["https://a.com/"]
        assert config.crawl.max_pages == 20
        assert config.crawl.max_depth == 3  # not in the file: default
        assert config.politeness.rate_limit == 2.0
        assert config.filters.exclude == [r"\.pdf$", "/login"]

    def test_json_gives_the_same(self, tmp_path):
        data = yaml.safe_load(YAML_CONFIG)
        from_json = load_config(write(tmp_path, "c.json", json.dumps(data)))
        assert from_json == load_config(write(tmp_path, "c.yml", YAML_CONFIG))

    @pytest.mark.parametrize(
        "name, text", [("c.yaml", ""), ("c.json", ""), ("c.yaml", "# only comments\n")]
    )
    def test_empty_file_means_defaults(self, tmp_path, name, text):
        assert load_config(write(tmp_path, name, text)) == CrawlerConfig()

    def test_empty_section(self, tmp_path):
        config = load_config(write(tmp_path, "c.yaml", "crawl:\nretry:\n"))
        assert config == CrawlerConfig()

    @pytest.mark.parametrize(
        "name, text, message",
        [
            (
                "c.yaml",
                "crawl:\n  max_pgaes: 5\n",
                "crawl: unknown setting 'max_pgaes', did you mean 'max_pages'?",
            ),
            (
                "c.yaml",
                "crawll: {}\n",
                "unknown setting 'crawll', did you mean 'crawl'?",
            ),
            (
                "c.yaml",
                "crawl:\n  max_pages: ten\n",
                "crawl.max_pages: must be a whole number, not 'ten'",
            ),
            (
                "c.yaml",
                "crawl:\n  max_pages: 1.5\n",
                "crawl.max_pages: must be a whole number",
            ),
            (
                "c.yaml",
                "politeness:\n  respect_robots: 1\n",
                "politeness.respect_robots: must be true or false",
            ),
            (
                "c.yaml",
                "politeness:\n  rate_limit: yes\n",
                "politeness.rate_limit: must be a number or null",
            ),
            (
                "c.yaml",
                "start_urls: https://a.com/\n",
                "start_urls: must be a list of strings",
            ),
            ("c.yaml", "crawl: 5\n", "crawl: must be a section"),
            ("c.yaml", "- a\n- b\n", "the file must hold settings"),
            ("c.yaml", "crawl: [\n", "cannot read the file"),
            ("c.json", "{'a': 1}", "cannot read the file"),
            ("c.toml", "", "use a .yaml, .yml or .json file"),
        ],
    )
    def test_errors_say_what_and_where(self, tmp_path, name, text, message):
        with pytest.raises(ConfigError) as error:
            load_config(write(tmp_path, name, text))
        assert message in str(error.value)
        assert name in str(error.value)  # the file is named

    def test_missing_file(self, tmp_path):
        with pytest.raises(ConfigError, match="file not found"):
            load_config(tmp_path / "nope.yaml")


class TestTemplate:
    def test_yaml_template_holds_the_defaults(self):
        config = CrawlerConfig.from_dict(yaml.safe_load(TEMPLATE_YAML))
        assert config.start_urls == ["https://quotes.toscrape.com/"]
        config.start_urls = []
        assert config == CrawlerConfig()  # the template is in sync with the code

    def test_template_documents_every_setting(self):
        data = yaml.safe_load(TEMPLATE_YAML)
        for section, values in CrawlerConfig().to_dict().items():
            if isinstance(values, dict):
                assert set(data[section]) == set(values), section

    @pytest.mark.parametrize("name", ["config.yaml", "config.json"])
    def test_write_and_load(self, tmp_path, name):
        path = write_template(tmp_path / "sub" / name)
        assert load_config(path).start_urls == ["https://quotes.toscrape.com/"]


class TestOverrides:
    def test_set(self):
        config = CrawlerConfig()
        config.set("crawl.max_pages", 10)
        config.set("politeness.rate_limit", 3)
        config.set("start_urls", ["https://a.com/"])
        assert config.crawl.max_pages == 10
        assert config.politeness.rate_limit == 3.0
        assert config.start_urls == ["https://a.com/"]

    def test_set_checks_names_and_types(self):
        config = CrawlerConfig()
        with pytest.raises(ConfigError, match="did you mean 'max_pages'"):
            config.set("crawl.max_page", 10)
        with pytest.raises(ConfigError, match="crawl.max_pages"):
            config.set("crawl.max_pages", "10")


class TestValidate:
    @pytest.mark.parametrize(
        "settings, message",
        [
            ({"crawl": {"max_pages": 0}}, "crawl.max_pages: must be at least 1, not 0"),
            ({"crawl": {"max_pages": -5}}, "crawl.max_pages: must be at least 1"),
            ({"crawl": {"max_depth": -1}}, "crawl.max_depth: must be 0 or more"),
            (
                {"crawl": {"progress_interval": 0}},
                "crawl.progress_interval: must be more",
            ),
            ({"crawl": {"max_concurrent": 0}}, "crawl.max_concurrent"),
            ({"politeness": {"rate_limit": 0}}, "politeness.rate_limit"),
            ({"timeouts": {"connect": -1}}, "timeouts.connect"),
            ({"timeouts": {"growth": 0.5}}, "timeouts.growth: must be at least 1"),
            (
                {"circuit_breaker": {"failure_rate": 1.5}},
                "circuit_breaker.failure_rate",
            ),
            (
                {"circuit_breaker": {"window": 5, "min_requests": 10}},
                "circuit_breaker.min_requests: must be at most window",
            ),
            ({"output": {"batch_size": 0}}, "output.batch_size"),
            ({"output": {"files": ["pages.xlsx"]}}, "unknown format '.xlsx'"),
            (
                {"filters": {"include": ["[a-"]}},
                r"filters.include: '\[a-' is not a valid",
            ),
            ({"filters": {"exclude": ["("]}}, "filters.exclude"),
            ({"session": {"proxies": ["socks5://p:1080"]}}, "session.proxies: 'socks5"),
            (
                {"start_urls": ["quotes.toscrape.com"]},
                "start_urls: 'quotes.toscrape.com'",
            ),
            ({"logging": {"level": "LOUD"}}, "logging.level: unknown level 'LOUD'"),
            ({"logging": {"backup_count": -1}}, "logging.backup_count"),
        ],
    )
    def test_values_are_checked(self, settings, message):
        with pytest.raises(ConfigError, match=message):
            CrawlerConfig.from_dict(settings)

    def test_file_values_are_checked(self, tmp_path):
        path = write(tmp_path, "c.yaml", "crawl:\n  max_pages: 0\n")
        with pytest.raises(ConfigError, match="crawl.max_pages: must be at least 1"):
            load_config(path)

    def test_null_means_no_limit(self):
        settings = {
            "crawl": {"progress_interval": None},
            "politeness": {"rate_limit": None},
        }
        config = CrawlerConfig.from_dict(settings)
        assert config.crawl.progress_interval is None

    def test_after_set(self):
        config = CrawlerConfig()
        config.set("filters.exclude", ["("])  # set() checks only the type
        with pytest.raises(ConfigError, match="filters.exclude"):
            config.validate()

    def test_get(self):
        assert CrawlerConfig().get("crawl.max_pages") == 100


class TestBuilding:
    def test_crawler_gets_the_settings(self, tmp_path):
        config = load_config(write(tmp_path, "c.yaml", YAML_CONFIG))
        config.set("retry.max_retries", 5)
        config.set("timeouts.total", 12)
        config.set("circuit_breaker.enabled", True)
        config.set("output.files", [str(tmp_path / "p.jsonl")])
        crawler = AdvancedCrawler(config)
        assert crawler.robots is not None
        assert crawler.rate_limiter.requests_per_second == 2.0
        assert crawler.retry_strategy.max_retries == 5
        assert crawler.total_timeout == 12.0
        assert isinstance(crawler.circuit_breaker, CircuitBreaker)
        assert isinstance(crawler.storage, JSONStorage)

    def test_defaults(self):
        crawler = AdvancedCrawler()
        assert crawler.robots is None
        assert crawler.circuit_breaker is None
        assert crawler.storage is None

    def test_crawl_kwargs(self, tmp_path):
        config = load_config(write(tmp_path, "c.yaml", YAML_CONFIG))
        kwargs = config.crawl_kwargs()
        assert kwargs["start_urls"] == ["https://a.com/"]
        assert kwargs["max_pages"] == 20
        assert kwargs["same_domain_only"] is True
        assert kwargs["include_patterns"] is None  # [] in the file: no filter
        assert kwargs["exclude_patterns"] == [r"\.pdf$", "/login"]

    def test_no_start_urls(self):
        with pytest.raises(ConfigError, match="start_urls"):
            CrawlerConfig().crawl_kwargs()

    def test_value_out_of_range(self):
        config = CrawlerConfig()
        config.set("retry.max_retries", -1)
        with pytest.raises(ConfigError, match="retry.max_retries: must be 0 or more"):
            AdvancedCrawler(config)

    @pytest.mark.parametrize(
        "name, kind",
        [
            ("p.jsonl", JSONStorage),
            ("p.json", JSONStorage),
            ("P.CSV", CSVStorage),
            ("p.db", SQLiteStorage),
            ("p.sqlite", SQLiteStorage),
        ],
    )
    def test_storage_by_extension(self, tmp_path, name, kind):
        assert isinstance(storage_for(tmp_path / name), kind)

    def test_json_is_formatted_jsonl_is_not(self, tmp_path):
        assert storage_for(tmp_path / "p.json").indent == 2
        assert storage_for(tmp_path / "p.jsonl").indent is None

    def test_unknown_format(self, tmp_path):
        with pytest.raises(ConfigError, match="unknown format '.xlsx'"):
            storage_for(tmp_path / "p.xlsx")

    def test_several_files(self, tmp_path):
        config = CrawlerConfig()
        config.set("output.files", [str(tmp_path / "p.jsonl"), str(tmp_path / "p.db")])
        assert isinstance(config.build_storage(), MultiStorage)
