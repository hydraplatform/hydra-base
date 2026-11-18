"""
Per-request database transaction.

    with request_transaction():
        ... call the API function ...

Commits on success, rolls back on any exception, and always closes the scoped
session, replacing the Spyne ``method_call`` / ``method_context_closed`` hooks.
Because hydra_base uses a thread-local scoped session, this must run in the
same thread as the API function.

STATUS: interface only (issue: ASGI app).
"""
from contextlib import contextmanager


@contextmanager
def request_transaction():
    raise NotImplementedError
    yield
