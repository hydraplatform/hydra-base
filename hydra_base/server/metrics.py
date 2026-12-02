"""
In-process request counters for the admin page. Per worker process, reset on
restart; not a replacement for real monitoring. Names are only recorded for
registered functions, so a client cannot grow the table by inventing names.
"""
import threading
import time
from collections import deque

_lock = threading.Lock()
_started = time.time()
_calls = {}          #(route, function) -> [count, client_errors, server_errors, total_seconds, last_time]
_recent = deque(maxlen=50)  #(time, route, function, status)


def record(route, name, status, seconds):
    with _lock:
        c = _calls.setdefault((route, name), [0, 0, 0, 0.0, 0.0])
        c[0] += 1
        if 400 <= status < 500:
            c[1] += 1
        elif status >= 500:
            c[2] += 1
        c[3] += seconds
        c[4] = time.time()
        if status >= 400:
            _recent.appendleft((time.time(), route, name, status))


def snapshot():
    with _lock:
        return {'started': _started, 'calls': {k: list(v) for k, v in _calls.items()},
                'recent': list(_recent)}


def reset():
    global _started
    with _lock:
        _calls.clear()
        _recent.clear()
        _started = time.time()
