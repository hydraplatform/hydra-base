"""
Authentication.

Sessions live in ``hydra_base.lib.service`` (opaque tokens, only their hashes
stored in ``tUserSession``), so a session made by this server, by hydra_base's
own ``login`` or by HWI is understood by all of them. This module is the only
place the server touches sessions.

Rules:
    * ``current_user`` is the ONLY source of user_id for API calls; nothing in
      the request body or the ``user_id`` cookie is trusted.
    * a failed login attempt is committed even though the request fails, so
      the failed-login counter and lockout work.
    * every function here must run inside ``request_transaction()``: session
      lookups can refresh ``last_seen`` and logout deletes a row.
    * ``get_remote_session`` is required for HWI. Its trust model is the same
      as the cookie's: whoever presents a valid session id is that session.
      The id is unguessable (256 bits), stored only as a hash, and expires.
"""
import logging

from .. import db
from ..api.errors import AuthenticationFailed
from ..exceptions import (HydraError, HydraLoginUserPasswordWrong,
                          HydraLoginUserNotFound, HydraLoginUserMaxAttemptsExceeded)

log = logging.getLogger(__name__)

COOKIE_NAME = 'beaker.session.id'


def _service():
    from ..lib import service
    return service


def login(username, password):
    """
    Check credentials and create a session.
    Returns ``(user_id, username, session_id)``; raises AuthenticationFailed.
    Must be called inside a request transaction.
    """
    if not isinstance(username, str) or not username:
        raise AuthenticationFailed()
    if password is None:
        raise AuthenticationFailed()
    try:
        user_id, session_id = _service().login(username, password)
    except HydraLoginUserPasswordWrong:
        #keep the incremented failed-login counter although the request fails
        try:
            db.DBSession.commit()
        except Exception:
            db.DBSession.rollback()
            log.exception("Could not record a failed login")
        raise AuthenticationFailed()
    except (HydraLoginUserNotFound, HydraLoginUserMaxAttemptsExceeded):
        raise AuthenticationFailed()
    except HydraError:
        raise AuthenticationFailed()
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


def current_user(session_id):
    """Return ``(user_id, username)`` for the request's session or raise AuthenticationFailed."""
    found = user_for_session(session_id)
    if found is None:
        raise AuthenticationFailed()
    return found
