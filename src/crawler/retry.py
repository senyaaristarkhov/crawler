"""Automatic retries with exponential backoff."""

import asyncio
import logging
import time
from collections import Counter
from dataclasses import dataclass, field

from errors import (
    CrawlerError,
    NetworkError,
    PermanentError,
    RateLimitError,
    ServerError,
    TransientError,
    classify_error,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RetryPolicy:
    """Retry settings for one error type.

    A field left as None is taken from the RetryStrategy itself.
    """

    max_retries: int | None = None
    base_delay: float | None = None
    backoff_factor: float | None = None

    def __post_init__(self):
        _check_settings(self.max_retries, self.base_delay, self.backoff_factor)


@dataclass
class RetryStats:
    """What happened in execute_with_retry() calls."""

    calls: int = 0
    succeeded: int = 0
    failed: int = 0
    # calls that failed at first but succeeded after one or more retries
    succeeded_after_retry: int = 0
    # every failed attempt, by error type: {"TransientError": 5, ...}
    errors_by_type: Counter = field(default_factory=Counter)
    retries: int = 0
    # time of a retry = pause before it + the retried attempt itself
    retry_time_total: float = 0.0
    # url -> "HTTP 404": calls that ended with a PermanentError
    permanent_errors: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "calls": self.calls,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "succeeded_after_retry": self.succeeded_after_retry,
            "errors_by_type": dict(self.errors_by_type),
            "retries": self.retries,
            "avg_retry_time": (
                self.retry_time_total / self.retries if self.retries else None
            ),
            "permanent_errors": dict(self.permanent_errors),
        }


def _check_settings(max_retries=None, base_delay=None, backoff_factor=None):
    if max_retries is not None and max_retries < 0:
        raise ValueError("max_retries must not be negative")
    if base_delay is not None and base_delay < 0:
        raise ValueError("base_delay must not be negative")
    if backoff_factor is not None and backoff_factor < 1:
        raise ValueError("backoff_factor must be at least 1")


def _first_set(value, default):
    return default if value is None else value


def _check_error_type(error_type, where: str):
    # Errors are classified before any check, so raw types such as
    # TimeoutError would never match: only our own classes make sense.
    if not (isinstance(error_type, type) and issubclass(error_type, CrawlerError)):
        raise TypeError(
            f"{where} must contain CrawlerError subclasses, got {error_type!r}"
        )


class RetryStrategy:
    """Calls an async function again when it fails with a retryable error.

    Every error is first classified with classify_error(). It is retried if
    it is an instance of one of retry_on and its type has retries left.
    Retries are counted per error type: with the default policies a page
    may get up to 3 retries after timeouts/503, but only 1 after HTTP 500.

    Before retry number n (0, 1, 2, ...) of an error type the strategy waits

        min(max_delay, base_delay * backoff_factor ** n)

    seconds, with max_retries, base_delay and backoff_factor taken from the
    policy of that type. If the server sent a longer Retry-After, that is
    used instead (also at most max_delay).

    Usage:
        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            policies={ServerError: RetryPolicy(max_retries=1)},
        )
        html = await strategy.execute_with_retry(crawler.fetch_url, url)
    """

    DEFAULT_RETRY_ON = (TransientError, NetworkError)

    # Pass policies={} to use the same settings for every error type.
    DEFAULT_POLICIES = {
        # 429: we are too fast, so start with a longer pause: 5, 10, 20 s
        RateLimitError: RetryPolicy(base_delay=5.0),
        # 500 is often a bug on the server: a retry rarely helps
        ServerError: RetryPolicy(max_retries=1),
        # refused / DNS: if two retries did not help, the host is down
        NetworkError: RetryPolicy(max_retries=2),
    }

    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_on: list[type[CrawlerError]] | None = None,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
        policies: dict[type[CrawlerError], RetryPolicy] | None = None,
    ):
        _check_settings(max_retries, base_delay, backoff_factor)
        if max_delay < 0:
            raise ValueError("max_delay must not be negative")
        if retry_on is None:
            retry_on = self.DEFAULT_RETRY_ON
        if policies is None:
            policies = self.DEFAULT_POLICIES
        for error_type in retry_on:
            _check_error_type(error_type, "retry_on")
        for error_type in policies:
            _check_error_type(error_type, "policies")

        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.retry_on = tuple(retry_on)
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.policies = dict(policies)
        self.stats = RetryStats()

    def reset_stats(self):
        self.stats = RetryStats()

    async def execute_with_retry(self, coro, *args, **kwargs):
        """Await coro(*args, **kwargs), retrying it on retryable errors.

        coro is an async function, not a coroutine object: a coroutine can
        be awaited only once, so the function is called again for every
        attempt. The first str argument (or url=...) is used as the URL in
        logs and errors.

        Every failed attempt is logged with the error type, URL, attempt
        number and the pause before the next one; every call ends with a
        "Result for <url>: success/failure ..." line. Counts go to
        self.stats (RetryStats).

        Returns the result of the first successful attempt. Raises the
        classified error (a CrawlerError, with the original exception as
        __cause__) when the error is not retryable or its retries ran out. Errors that
        classify_error() does not know are raised unchanged.
        """
        if asyncio.iscoroutine(coro):
            raise TypeError("pass the async function itself: f, not f()")
        url = self._find_url(args, kwargs)
        stats = self.stats
        stats.calls += 1
        started = time.monotonic()
        last_error_at = None  # to time each retry

        retries: Counter[type] = Counter()  # retries made, per error type
        while True:
            attempt = retries.total() + 1
            try:
                result = await coro(*args, **kwargs)
            except Exception as e:
                now = time.monotonic()
                self._time_retry(last_error_at, now)
                error = classify_error(e, url)
                if error is None:
                    # Not a download error, most likely a bug: no retries.
                    # Counted, but logging it is up to the caller.
                    stats.failed += 1
                    stats.errors_by_type[type(e).__name__] += 1
                    raise
                error_type = type(error)
                stats.errors_by_type[error_type.__name__] += 1
                done = retries[error_type]
                if not self.should_retry(error, done):
                    self._record_failure(error, url, attempt, now - started)
                    if error is e:
                        raise
                    raise error from e

                delay = self.get_delay(error, done)
                logger.warning(
                    "%s on %s (attempt %d): %s -> retry %d/%d in %.1f s",
                    error_type.__name__,
                    url,
                    attempt,
                    error,
                    done + 1,
                    self.max_retries_for(error),
                    delay,
                )
                await asyncio.sleep(delay)
                retries[error_type] += 1
                last_error_at = now
            else:
                now = time.monotonic()
                self._time_retry(last_error_at, now)
                stats.succeeded += 1
                if attempt > 1:
                    stats.succeeded_after_retry += 1
                    logger.info(
                        "Result for %s: success after %d retr%s (%.1f s)",
                        url,
                        attempt - 1,
                        "y" if attempt == 2 else "ies",
                        now - started,
                    )
                else:
                    logger.debug("Result for %s: success", url)
                return result

    def _time_retry(self, last_error_at: float | None, now: float):
        if last_error_at is not None:  # this attempt was a retry
            self.stats.retries += 1
            self.stats.retry_time_total += now - last_error_at

    def _record_failure(
        self, error: CrawlerError, url: str | None, attempts: int, elapsed: float
    ):
        retryable = isinstance(error, self.retry_on)
        self.stats.failed += 1
        if isinstance(error, PermanentError):
            self.stats.permanent_errors[url] = str(error)
        logger.warning(
            "Result for %s: failure, %s (%s), %s (%d attempt%s, %.1f s)",
            url,
            type(error).__name__,
            error,
            "retries exhausted" if retryable else "not retryable",
            attempts,
            "" if attempts == 1 else "s",
            elapsed,
        )

    def should_retry(self, error: CrawlerError, retries_done: int) -> bool:
        """retries_done: retries already made after errors of this type."""
        if not isinstance(error, self.retry_on):
            return False
        return retries_done < self.max_retries_for(error)

    def get_delay(self, error: CrawlerError, retries_done: int) -> float:
        """Pause before the next retry of this error type."""
        policy = self.policy_for(error)
        delay = policy.base_delay * policy.backoff_factor**retries_done
        delay = min(self.max_delay, delay)
        if error.retry_after is not None:
            delay = max(delay, min(error.retry_after, self.max_delay))
        return delay

    def max_retries_for(self, error: CrawlerError) -> int:
        return self.policy_for(error).max_retries

    def policy_for(self, error: CrawlerError) -> RetryPolicy:
        """Settings for an error, with no None fields.

        Taken from the policy of the nearest error type in the inheritance
        chain (ServerError -> TransientError -> CrawlerError); the fields it
        leaves as None come from the strategy itself.
        """
        policy = next(
            (self.policies[cls] for cls in type(error).__mro__ if cls in self.policies),
            RetryPolicy(),
        )
        return RetryPolicy(
            max_retries=_first_set(policy.max_retries, self.max_retries),
            base_delay=_first_set(policy.base_delay, self.base_delay),
            backoff_factor=_first_set(policy.backoff_factor, self.backoff_factor),
        )

    @staticmethod
    def _find_url(args: tuple, kwargs: dict) -> str | None:
        if isinstance(kwargs.get("url"), str):
            return kwargs["url"]
        return next((arg for arg in args if isinstance(arg, str)), None)
