"""Circuit breaker: stop sending requests to a domain that keeps failing."""

import asyncio
import logging
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from errors import NetworkError, TransientError, classify_error

logger = logging.getLogger(__name__)

CLOSED = "closed"  # normal work
OPEN = "open"  # the domain is blocked for recovery_time seconds
HALF_OPEN = "half_open"  # one trial request decides: close or open again


@dataclass
class _Circuit:
    """State of one domain."""

    window: int
    state: str = CLOSED
    results: deque = field(init=False)  # True = failed, False = succeeded
    open_until: float = 0.0
    trial_running: bool = False
    times_opened: int = 0
    # Set (and replaced by a new one) when the trial request finishes.
    trial_done: asyncio.Event = field(default_factory=asyncio.Event)

    def __post_init__(self):
        self.results = deque(maxlen=self.window)


class CircuitBreaker:
    """Blocks a domain for a while when too many of its requests fail.

    For every domain it remembers the results of the last `window`
    requests. A request failed if it ended with a server or network
    problem (TransientError, NetworkError: 503, 500, 429, timeouts,
    refused connections). Answers like 404 count as successes: the server
    is alive, the page just does not exist.

        closed ──(failure_rate of the last `window` failed)──> open
        open ──(recovery_time passed)──> half_open
        half_open ──(trial request succeeded)──> closed
        half_open ──(trial request failed)──> open

    The rate is checked once a domain has at least min_requests results.
    While a domain is open or its trial request runs, other requests to
    it wait.

    Usage:
        async with breaker.request(domain):
            await download()
    """

    FAILURES = (TransientError, NetworkError)

    def __init__(
        self,
        failure_rate: float = 0.5,
        window: int = 10,
        min_requests: int = 5,
        recovery_time: float = 30.0,
    ):
        if not 0 < failure_rate <= 1:
            raise ValueError("failure_rate must be in (0, 1]")
        if window < 1 or not 1 <= min_requests <= window:
            raise ValueError("need window >= 1 and 1 <= min_requests <= window")
        if recovery_time < 0:
            raise ValueError("recovery_time must not be negative")
        self.failure_rate = failure_rate
        self.window = window
        self.min_requests = min_requests
        self.recovery_time = recovery_time
        self._circuits: defaultdict[str, _Circuit] = defaultdict(
            lambda: _Circuit(window)
        )

    @asynccontextmanager
    async def request(self, domain: str):
        """Wait until the domain may be requested; record how it ended."""
        trial = await self.before_request(domain)
        try:
            yield
        except BaseException as e:
            self.after_request(domain, e, trial)
            raise
        self.after_request(domain, None, trial)

    async def before_request(self, domain: str) -> bool:
        """Wait until a request may be sent.

        Returns True if this request is the trial of a half-open domain:
        pass it on to after_request().
        """
        circuit = self._circuits[domain]
        while True:
            if circuit.state == CLOSED:
                return False
            if circuit.state == OPEN:
                left = circuit.open_until - time.monotonic()
                if left > 0:
                    await asyncio.sleep(left)
                    continue
                circuit.state = HALF_OPEN
                logger.info("Circuit for %s is half-open: one trial request", domain)
            # HALF_OPEN: the first request is the trial, the rest wait for it.
            if not circuit.trial_running:
                circuit.trial_running = True
                return True
            await circuit.trial_done.wait()

    def after_request(
        self, domain: str, error: BaseException | None = None, trial: bool = False
    ):
        """Record how a request that passed before_request() ended."""
        circuit = self._circuits[domain]
        failed = self._is_failure(error)
        if trial:
            circuit.trial_running = False
            if failed is True:
                self._open(domain, circuit, "the trial request failed")
            elif failed is False:
                circuit.state = CLOSED
                circuit.results.clear()
                logger.info("Circuit for %s is closed: the domain recovered", domain)
            # failed is None: the domain stays half-open, a waiter tries next
            circuit.trial_done.set()
            circuit.trial_done = asyncio.Event()
            return
        # A request sent before the domain was opened may end later:
        # only results of a closed domain count.
        if circuit.state != CLOSED or failed is None:
            return
        circuit.results.append(failed)
        failures = sum(circuit.results)
        if (
            len(circuit.results) >= self.min_requests
            and failures / len(circuit.results) >= self.failure_rate
        ):
            self._open(
                domain,
                circuit,
                f"{failures} of the last {len(circuit.results)} requests failed",
            )

    def get_stats(self) -> dict:
        """{domain: {"state": ..., "times_opened": ...}}"""
        return {
            domain: {"state": circuit.state, "times_opened": circuit.times_opened}
            for domain, circuit in self._circuits.items()
        }

    def _open(self, domain: str, circuit: _Circuit, reason: str):
        circuit.state = OPEN
        circuit.open_until = time.monotonic() + self.recovery_time
        circuit.times_opened += 1
        circuit.results.clear()
        logger.warning(
            "Circuit for %s is open for %.1f s: %s",
            domain,
            self.recovery_time,
            reason,
        )

    def _is_failure(self, error: BaseException | None) -> bool | None:
        """True: server/network trouble; False: the server answered;
        None: tells nothing about the domain (a bug, a cancelled task)."""
        if error is None:
            return False
        classified = classify_error(error)
        if classified is None:
            return None
        return isinstance(classified, self.FAILURES)
