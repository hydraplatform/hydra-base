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

import inspect
import logging
import threading
import time
from functools import wraps
from .. import db, config
from ..db.model import Perm, User, Role, RolePerm, RoleUser
from sqlalchemy.orm.exc import NoResultFound
from ..exceptions import PermissionError

_perm_cache = threading.local()

#Seconds a positive permission check is cached for before being re-verified
#against the DB. Keeps check_perm fast for hot paths while bounding how long
#a revoked permission/role can remain (incorrectly) usable.
PERM_CACHE_TTL = config.getint('permissions', 'cache_ttl', 30)


#'enforce' (default): a failed check raises PermissionError.
#'audit': a failed check is logged ("WOULD DENY") and allowed. For rolling the
#enforcement out: run in audit mode, grant whatever the log shows real users
#need, then switch to enforce. Set with ``[permissions] mode`` in hydra.ini.
PERM_MODE = str(config.get('permissions', 'mode', 'enforce')).strip().lower()

log = logging.getLogger(__name__)


def _deny(message):
    if PERM_MODE == 'audit':
        log.warning("WOULD DENY (audit mode): %s", message)
        return
    raise PermissionError(message)


def check_perm(user_id, permission_code):
    """
        Checks whether a user has permission to perform an action.
        The permission_code parameter should be a permission contained in tPerm.

        If the user does not have permission to perfom an action, a permission
        error is thrown.
    """
    if user_id is None:
        return _deny("Permission denied. No user for permission %s" % permission_code)

    cache = _perm_cache.__dict__.setdefault('cache', {})
    key = (user_id, permission_code)
    cached_at = cache.get(key)
    if cached_at is not None and time.time() - cached_at < PERM_CACHE_TTL:
        return

    try:
        perm = db.DBSession.query(Perm).filter(Perm.code==permission_code).one()
    except NoResultFound:
        return _deny("Nonexistent permission type: %s"%(permission_code))

    #the roles in which the user has the permission. An empty result means no.
    granted = db.DBSession.query(RoleUser.role_id)\
        .join(RolePerm, RolePerm.role_id == RoleUser.role_id)\
        .filter(RolePerm.perm_id == perm.id)\
        .filter(RoleUser.user_id == user_id)\
        .first()

    if granted is None:
        return _deny("Permission denied. User %s does not have permission %s"%
                     (user_id, permission_code))

    cache[key] = time.time()

def check_role(user_id, role_code):
    """
        Checks whether a user has been assigned the specified role
        The role_code parameter should be a role code contained in tRole.

        If the user does not have code a permission error is thrown.
    """
    if user_id is None:
        return _deny("Permission denied. No user for role %s" % role_code)

    try:
        role = db.DBSession.query(Role).filter(Role.code==role_code).one()
    except NoResultFound:
        return _deny("Nonexistent role type: %s"%(role_code))

    assigned = db.DBSession.query(RoleUser.role_id)\
        .filter(RoleUser.role_id == role.id)\
        .filter(RoleUser.user_id == user_id)\
        .first()

    if assigned is None:
        return _deny("Permission denied. User %s does not have role %s"%
                     (user_id, role_code))



def required_perms(*req_perms):
    """
       Decorator applied to functions requiring caller to possess permission
       Takes args tuple of required perms and raises PermissionsError
       via check_perm if these are not a subset of user perms
    """
    def dec_wrapper(wfunc):
        @wraps(wfunc)
        def wrapped(*args, **kwargs):
            user_id = kwargs.get("user_id")

            #bind this here so that the 'updated by' columns can be updated
            #automatically in the DB, in order to ensure correct auditing
            db.DBSession.user_id = user_id

            for perm in req_perms:
                check_perm(user_id, perm)

            return wfunc(*args, **kwargs)

        #lets tools (the API manifest, the admin UI, audits) see what a function needs
        wrapped.required_perms = tuple(getattr(wfunc, 'required_perms', ())) + tuple(req_perms)
        return wrapped
    return dec_wrapper

def required_perms_unless_self(perm, target):
    """
       Like ``required_perms(perm)``, but no permission is needed when the caller
       is acting on their own account. ``target`` takes the bound arguments (a
       dict) and returns the id of the user being acted on, so people can always
       change their own password and name without being given ``edit_user``.
    """
    def dec_wrapper(wfunc):
        signature = inspect.signature(wfunc)

        @wraps(wfunc)
        def wrapped(*args, **kwargs):
            user_id = kwargs.get("user_id")
            db.DBSession.user_id = user_id
            bound = signature.bind_partial(*args, **kwargs).arguments
            if user_id is None or str(target(bound)) != str(user_id):
                check_perm(user_id, perm)
            return wfunc(*args, **kwargs)

        wrapped.required_perms = tuple(getattr(wfunc, 'required_perms', ())) + (perm + ' (unless acting on yourself)',)
        return wrapped
    return dec_wrapper

def required_role(req_role):
    """
       Decorator applied to functions requiring caller to possess the specified role
    """
    def dec_wrapper(wfunc):
        @wraps(wfunc)
        def wrapped(*args, **kwargs):
            user_id = kwargs.get("user_id")
            check_role(user_id, req_role)

            return wfunc(*args, **kwargs)

        return wrapped
    return dec_wrapper
