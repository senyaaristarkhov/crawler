"""Crawler error types and classification of raw exceptions.

CrawlerError
├── TransientError      temporary: 408, 502, 503, 504 -> retry
│   ├── RateLimitError  429 Too Many Requests -> retry with longer pauses
│   ├── ServerError     500 Internal Server Error -> retry a few times
│   └── RequestTimeoutError  asyncio.TimeoutError and aiohttp timeouts
├── PermanentError      401, 403, 404 and other 4xx -> do not retry
├── NetworkError        connection refused, DNS, dropped connection
└── ParseError          the page cannot be decoded or parsed
"""

import aiohttp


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
