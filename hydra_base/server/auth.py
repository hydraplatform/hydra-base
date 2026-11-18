"""
Authentication.

Responsibilities:
    * login(username, password): checks credentials (rate limited per IP and
      per username), issues an opaque random session token.
    * Session store: tokens are stored hashed in a DB table with expiry and
      revocation. No pickled data, no files, no built-in signing key.
    * Legacy carrier: the token is accepted from / set as the
      ``beaker.session.id`` cookie so existing clients keep working;
      ``Authorization: Bearer`` is accepted for new clients.
    * get_remote_session(session_id): REQUIRED for interaction with HWI.
      Validates a session created elsewhere and adopts it locally. The trust
      mechanism between HWI and the server is to be documented in the
      sessions issue before the session store is replaced.
    * ``current_user(request)`` is the ONLY source of user_id for API calls.

STATUS: interface only (issues: opaque sessions, auth hardening).
"""


def login(username, password, client_ip=None):
    raise NotImplementedError


def logout(token):
    raise NotImplementedError


def get_remote_session(session_id):
    raise NotImplementedError


def current_user(request):
    """Return (user_id, username) for the request or raise AuthenticationFailed."""
    raise NotImplementedError
