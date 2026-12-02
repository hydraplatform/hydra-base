"""
Per-request database transaction.

    with request_transaction():
        ... call the API function ...

Commits on success, rolls back on any exception, and always removes the
scoped session. Unlike ``hydra_base.db.commit_transaction`` a failed commit
raises, so the client is told instead of being sent a success response.

hydra_base uses a thread-local scoped session, so this must run in the same
thread as the API function (the server runs each request in one worker thread).
"""
from contextlib import contextmanager


@contextmanager
def request_transaction():
    from .. import db
    try:
        yield
        db.DBSession.commit()
    except BaseException:
        db.DBSession.rollback()
        raise
    finally:
        db.set_audit_user(None)  #the worker thread is reused
        db.DBSession.remove()
