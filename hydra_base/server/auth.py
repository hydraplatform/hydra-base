"""
Authentication.

Sessions live in ``hydra_base.lib.service`` (opaque tokens, only their hashes
stored in ``tUserSession``), so a session made by this server, by hydra_base's
own ``login`` or by HWI is understood by all of them. This module is the only
place the server touches sessions.

Rules:
    * ``current_user`` is the ONLY source of user_id for API calls; nothing in
      the request body or the ``user_id`` cookie is trusted. It takes the session
      id and, as a fallback, an OAuth bearer token (``bearer.py``).
    * a failed login attempt is committed even though the request fails, so
      the failed-login counter and lockout work.
    * every function here must run inside ``request_transaction()``: session
      lookups can refresh ``last_seen`` and logout deletes a row.
    * ``get_remote_session`` is required for HWI. Its trust model is the same
      as the cookie's: whoever presents a valid session id is that session.
      The id is unguessable (256 bits), stored only as a hash, and expires.
"""
import logging

import bcrypt

from .. import db
from ..api.errors import AuthenticationFailed
from . import bearer
from .ratelimit import login_limiter
from ..exceptions import (HydraError, HydraLoginUserPasswordWrong,
                          HydraLoginUserNotFound, HydraLoginUserMaxAttemptsExceeded)

log = logging.getLogger(__name__)

COOKIE_NAME = 'beaker.session.id'


def _service():
    from ..lib import service
    return service


_dummy_hash = None


def _spend_password_time(password):
    """
    Do the work a real password check does, so a login for an unknown or locked
    account takes as long as a wrong password and the response time does not
    reveal which usernames exist.
    """
    global _dummy_hash
    if _dummy_hash is None:
        _dummy_hash = bcrypt.hashpw(b'dummy', bcrypt.gensalt())
    try:
        bcrypt.checkpw(str(password).encode('utf-8')[:72], _dummy_hash)
    except Exception:
        pass


def _failed(username, password, client, reason):
    login_limiter.fail(client)
    _spend_password_time(password)
    log.warning("Failed login (%s) for %r from %s", reason, str(username)[:60], client)
    raise AuthenticationFailed()


def login(username, password, client=None):
    """
    Check credentials and create a session.
    Returns ``(user_id, username, session_id)``; raises AuthenticationFailed, or
    TooManyRequests when ``client`` has failed too often recently.
    Must be called inside a request transaction.
    """
    login_limiter.check(client)  #before the password is looked at
    if not isinstance(username, str) or not username or len(username) > 255:
        _failed(username, password, client, 'bad username')
    if not isinstance(password, str):
        _failed(username, '', client, 'bad password')
    from ..lib.users import is_password_login_disabled
    if is_password_login_disabled(username):
        #second-factor-only accounts (flag set by HWI) may not get a session with a password; the
        #answer is the same 401 as a wrong password
        _failed(username, password, client, 'password login disabled')
    try:
        user_id, session_id = _service().login(username, password)
    except HydraLoginUserPasswordWrong:
        #keep the incremented failed-login counter although the request fails
        try:
            db.DBSession.commit()
        except Exception:
            db.DBSession.rollback()
            log.exception("Could not record a failed login")
        login_limiter.fail(client)
        log.warning("Failed login (wrong password) for %r from %s", username[:60], client)
        raise AuthenticationFailed()
    except HydraLoginUserNotFound:
        _failed(username, password, client, 'unknown user')
    except HydraLoginUserMaxAttemptsExceeded:
        _failed(username, password, client, 'account locked')
    except HydraError:
        _failed(username, password, client, 'error')
    return int(user_id), username, session_id


def user_for_session(session_id):
    """Return ``(user_id, username)`` for a session id, or None."""
    if not session_id:
        return None
    try:
        session = _service().get_session_user(session_id)
    except Exception:
        log.exception("Session lookup failed")
        return None
    if session is None:
        return None
    user_id = session.get('user_id')
    if user_id is None:
        return None
    return int(user_id), session.get('username')


def logout(session_id):
    if session_id:
        _service().logout(session_id)
    return 'OK'


def get_remote_session(session_id):
    """
    Adopt a session created elsewhere (HWI). Returns ``(user_id, username)`` or
    None if the session does not exist or has expired. Presenting the id is
    the proof, exactly as with the cookie; nothing is created or extended
    beyond what the session already allowed.
    """
    return user_for_session(session_id)


def current_user(session_id, bearer_token=None):
    """
    Return ``(user_id, username)`` for the request or raise AuthenticationFailed.

    The session is looked up first. Only if there is none, and the request carried a bearer token, is the
    token checked with the configured OAuth provider (``bearer.py``; off unless ``[oauth] introspection_url``
    is set). A token that is not accepted gives the same AuthenticationFailed as a missing session.
    """
    found = user_for_session(session_id)
    if found is None and bearer_token:
        found = bearer.authenticate_token(bearer_token)
    if found is None:
        raise AuthenticationFailed()
    return found
