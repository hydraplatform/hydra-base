"""
Per-client throttling of failed logins.

The account lockout in hydra_base (N failed logins locks the *account*) stops
password guessing against one user but lets anyone lock any user out, and does
nothing about one client trying many users. This adds a limit per client
address: after ``max_failures`` failed logins inside ``window`` seconds the
client gets 429 until the oldest failure ages out.

* Only failures count, and a successful login does NOT clear them; otherwise a
  client with one valid account could reset its own counter between guesses.
* A throttled client is refused before its password is looked at, so a 429
  reveals nothing about the credentials.
* State is per process and in memory (bounded); behind several workers the
  effective limit is per worker.
"""
import threading
import time
from collections import deque

from ..api.errors import TooManyRequests

MAX_CLIENTS = 10000


class FailureLimiter:
    def __init__(self, max_failures=10, window=300):
        self.max_failures = max_failures
        self.window = window
        self._lock = threading.Lock()
        self._failures = {}  #client -> deque of timestamps

    @property
    def enabled(self):
        return self.max_failures > 0 and self.window > 0

    def _trim(self, times, now):
        while times and now - times[0] >= self.window:
            times.popleft()

    def check(self, client, now=None):
        """Raise TooManyRequests if ``client`` has used up its failures."""
        if not (self.enabled and client):
            return
        now = time.time() if now is None else now
        with self._lock:
            times = self._failures.get(client)
            if not times:
                return
            self._trim(times, now)
            if not times:
                del self._failures[client]
            elif len(times) >= self.max_failures:
                raise TooManyRequests(int(self.window - (now - times[0])) + 1)

    def fail(self, client, now=None):
        if not (self.enabled and client):
            return
        now = time.time() if now is None else now
        with self._lock:
            if client not in self._failures and len(self._failures) >= MAX_CLIENTS:
                #bounded memory: forget clients whose failures have all aged out, else the oldest
                for key in [k for k, v in self._failures.items() if not v or now - v[-1] >= self.window]:
                    del self._failures[key]
                if len(self._failures) >= MAX_CLIENTS:
                    del self._failures[next(iter(self._failures))]
            times = self._failures.setdefault(client, deque())
            self._trim(times, now)
            times.append(now)

    def reset(self):
        with self._lock:
            self._failures.clear()


login_limiter = FailureLimiter()


def configure(max_failures, window):
    login_limiter.max_failures = max_failures
    login_limiter.window = window
    login_limiter.reset()


def client_address(request, proxy_hops=0):
    """
    The client's address. With ``proxy_hops`` = 0 it is the socket peer. Behind
    that many trusted reverse proxies it is the address the nearest untrusted
    hop reported in X-Forwarded-For (counting from the right, since each proxy
    appends to the header and anything further left is client-controlled).
    """
    peer = request.client.host if request.client else None
    if proxy_hops <= 0:
        return peer
    forwarded = [p.strip() for p in request.headers.get('x-forwarded-for', '').split(',') if p.strip()]
    if len(forwarded) >= proxy_hops:
        return forwarded[-proxy_hops]
    return peer
