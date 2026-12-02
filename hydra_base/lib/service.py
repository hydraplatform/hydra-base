#!/usr/bin/env python
# -*- coding: utf-8 -*-

# (c) Copyright 2013 to 2017 University of Manchester
#
# HydraPlatform is free software: you can redistribute it and/or modify
# it under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# HydraPlatform is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with HydraPlatform.  If not, see <http://www.gnu.org/licenses/>
#

"""
Login sessions.

A session is an opaque random token (``secrets.token_urlsafe``). Only its
SHA-256 hash is stored, in ``tUserSession``, so nothing in the database can be
replayed as a login and nothing is unpickled. A session ends when it is
logged out (row deleted), when it has been idle for ``[COOKIES] SESSION_IDLE_HOURS``
(default 168), or when it reaches ``[COOKIES] SESSION_MAX_HOURS`` (default 168).
0 disables a limit.

Rows are written through the normal ``DBSession``, so they are committed with
the caller's transaction, like every other hydra_base change.
"""
import datetime
import hashlib
import logging
import secrets

from .. import util
from .. import config
from .. import db
from ..db.model import User, UserSession
from ..exceptions import HydraError

__all__ = ['login', 'create_session', 'logout', 'get_session_user', 'revoke_user_sessions']

log = logging.getLogger(__name__)

DEFAULT_IDLE_HOURS = 168
DEFAULT_MAX_HOURS = 168
#last_seen is refreshed at most this often, so reads do not become writes
TOUCH_INTERVAL = datetime.timedelta(minutes=5)


def _hash(token):
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def _hours(option, default):
    try:
        return float(config.get('COOKIES', option, default))
    except (TypeError, ValueError):
        return float(default)


def _now():
    return datetime.datetime.utcnow()


def login(username, password, **kwargs):
    """
        Login a user, returning their user_id and a new session id.

        This does the DB login to check the credentials, and then creates a session
        so that requests from apps do not need to perform a login

        args:
            username (string): The user's username
            password(string): The user's password (unencrypted)
        returns:
            A tuple (user_id, session_id)
        raises:
            HydraError if the login fails
    """

    user_id = util.hdb.login_user(username, password)

    return (user_id, _new_session(user_id))


def create_session(user_id, **kwargs):
    """
        Create a session for a user whose identity has already been established
        elsewhere, for example by HWI after a second factor. No password is
        checked, so this is for in-process callers only and is not exposed on the
        wire.

        returns:
            A tuple (user_id, session_id)
    """
    if db.DBSession.query(User.id).filter(User.id == int(user_id)).first() is None:
        raise HydraError("User {0} not found".format(user_id))

    return (int(user_id), _new_session(int(user_id)))


def _new_session(user_id):
    """ Store a new session for ``user_id`` and return its token (only the hash is kept) """
    now = _now()
    max_hours = _hours('SESSION_MAX_HOURS', DEFAULT_MAX_HOURS)
    token = secrets.token_urlsafe(32)

    #expired sessions are removed whenever someone logs in
    db.DBSession.query(UserSession).filter(UserSession.expires_at < now).delete(synchronize_session=False)
    db.DBSession.add(UserSession(
        token_hash=_hash(token),
        user_id=user_id,
        cr_date=now,
        last_seen=now,
        expires_at=now + datetime.timedelta(hours=max_hours) if max_hours > 0 else None,
    ))
    db.DBSession.flush()

    return token

def logout(session_id, **kwargs):
    """
        Logout a user, ending their session and returning 'OK'

        args:
            session_id (string): The session ID to end
        returns:
            'OK'
    """
    if session_id:
        db.DBSession.query(UserSession).filter(
            UserSession.token_hash == _hash(str(session_id))).delete(synchronize_session=False)
        db.DBSession.flush()

    return 'OK'

def revoke_user_sessions(user_id, except_session_id=None):
    """
        End every session of a user (for example after a password change or a
        suspected leak), optionally keeping one. Returns the number ended.
    """
    query = db.DBSession.query(UserSession).filter(UserSession.user_id == user_id)
    if except_session_id:
        query = query.filter(UserSession.token_hash != _hash(str(except_session_id)))
    count = query.delete(synchronize_session=False)
    db.DBSession.flush()
    return count

def get_session_user(session_id, **kwargs):
    """
        Given a session ID, get the user it belongs to

        args:
            session_id (string): The session ID

        returns:
            A dict with 'user_id' and 'username', or None if the session does
            not exist, has expired, or its user no longer exists.
    """
    if not session_id or not isinstance(session_id, str):
        return None

    row = db.DBSession.query(UserSession, User.username)\
        .join(User, User.id == UserSession.user_id)\
        .filter(UserSession.token_hash == _hash(session_id)).first()
    if row is None:
        return None
    sess, username = row

    now = _now()
    idle_hours = _hours('SESSION_IDLE_HOURS', DEFAULT_IDLE_HOURS)
    if (sess.expires_at is not None and sess.expires_at <= now) or \
       (idle_hours > 0 and now - sess.last_seen > datetime.timedelta(hours=idle_hours)):
        db.DBSession.delete(sess)
        db.DBSession.flush()
        return None

    if now - sess.last_seen > TOUCH_INTERVAL:
        sess.last_seen = now
        db.DBSession.flush()

    return {'user_id': sess.user_id, 'username': username}
