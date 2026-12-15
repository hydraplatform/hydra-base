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

from sqlalchemy import func, text
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.orm.exc import NoResultFound

from .objects import JSONObject
from ..db.model import User, Role, Perm, RoleUser, RolePerm, Project, Network
from ..exceptions import ResourceNotFoundError, HydraError, HydraLoginUserNotFound
from .. import db
from .. import config
from ..util.permissions import required_perms

import bcrypt
import logging

log = logging.getLogger(__name__)

def _get_user_id(username):
    try:
        rs = db.DBSession.query(User.id).filter(User.username==username).one()
        return rs.id
    except:
        return None

def _get_user(user_id, **kwargs):
    try:
        user_i = db.DBSession.query(User).filter(User.id==user_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("User %s does not exist"%user_id)

    return user_i

def _get_role(role_id,**kwargs):
    try:
        role_i = db.DBSession.query(Role).filter(Role.id==role_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("Role %s does not exist"%role_id)

    return role_i

def _get_perm(perm_id,**kwargs):
    try:
        perm_i = db.DBSession.query(Perm).filter(Perm.id==perm_id).one()
    except NoResultFound:
        raise ResourceNotFoundError("Permission %s does not exist"%perm_id)

    return perm_i

@required_perms("get_user")
def get_username(uid,**kwargs):
    """
        Return the username of a given user_id
    """
    rs = db.DBSession.query(User.username).filter(User.id==uid).one()

    if rs is None:
        raise ResourceNotFoundError("User with ID %s not found"%uid)

    return rs.username

@required_perms("get_user")
def get_usernames_like(username,**kwargs):
    """
        Return a list of usernames like the given string.
    """
    checkname = "%%%s%%"%username
    rs = db.DBSession.query(User.username).filter(User.username.like(checkname)).all()
    return [r.username for r in rs]

@required_perms("get_user")
def get_users_like(username,**kwargs):
    """
        Return a list of usernames like the given string.
    """
    checkname = "%%%s%%"%username
    rs = db.DBSession.query(User.username, User.id).filter(User.username.like(checkname)).all()
    return [JSONObject({'username': r.username, 'id': r.id}) for r in rs]

@required_perms("add_user")
def add_user(user, **kwargs):
    """
        Add a user
    """
    u = User()

    u.username     = user.username
    u.display_name = user.display_name

    user_id = _get_user_id(u.username)

    #If the user is already there, cannot add another with
    #the same username.
    if user_id is not None:
        raise HydraError("User %s already exists!"%user.username)

    u.password = bcrypt.hashpw(str(user.password).encode('utf-8'), bcrypt.gensalt())

    db.DBSession.add(u)
    db.DBSession.flush()

    return u

@required_perms("edit_user")
def update_user_display_name(user, **kwargs):
    """
        Update a user's display name
    """
    try:
        user_i = db.DBSession.query(User).filter(User.id == user.id).one()
        user_i.display_name = user.display_name
        return user_i
    except NoResultFound:
        raise ResourceNotFoundError("User (id=%s) not found"%(user.id))

@required_perms("edit_user")
def update_user_password(new_pwd_user_id, new_password, **kwargs):
    """
        Update a user's password
    """
    try:
        user_i = db.DBSession.query(User).filter(User.id == new_pwd_user_id).one()
        user_i.password = bcrypt.hashpw(str(new_password).encode('utf-8'), bcrypt.gensalt())
        reset_failed_logins(user_i.username, flush=False, **kwargs)
        db.DBSession.flush()
        return user_i
    except NoResultFound:
        raise ResourceNotFoundError("User (id=%s) not found"%(new_pwd_user_id))

@required_perms("edit_user")
def set_password_login_disabled(usernames, disabled=True, **kwargs):
    """
        Set (or clear) the password_login_disabled flag for the named users, in bulk.
        A flagged user is refused by hydra-server's username/password login and must use an OAuth
        bearer token instead. Returns the number of users changed.
    """
    usernames = list(usernames)
    changed = 0
    for i in range(0, len(usernames), 500):
        changed += (db.DBSession.query(User)
                    .filter(User.username.in_(usernames[i:i + 500]), User.password_login_disabled != bool(disabled))
                    .update({User.password_login_disabled: bool(disabled)}, synchronize_session=False))
    db.DBSession.flush()
    return changed

def is_password_login_disabled(username):
    """
        Is this user barred from password login? Used before authentication, so it takes no user_id and
        reveals nothing but the flag. Unknown users are not barred (the password check fails for them anyway).
    """
    flag = db.DBSession.query(User.password_login_disabled).filter(User.username == username).scalar()
    return bool(flag)

@required_perms("get_user")
def get_user(uid, **kwargs):
    """
        Get a user by ID
    """
    user_id=kwargs.get('user_id')
    if uid is None:
        uid = user_id
    user_i = _get_user(uid)
    return user_i

@required_perms("get_user")
def get_user_by_name(uname, **kwargs):
    """
        Get a user by username
    """
    try:
        user_i = db.DBSession.query(User).filter(User.username == uname).one()
        return user_i
    except NoResultFound:
        return None

@required_perms("get_user")
def get_user_by_id(uid,**kwargs):
    """
        Get a user by username
    """
    user_id = kwargs.get('user_id')
    try:
        user_i = _get_user(uid)
        return user_i
    except NoResultFound:
        return None

@required_perms("edit_user")
def delete_user(deleted_user_id,**kwargs):
    """
        Delete a user
    """
    try:
        user_i = db.DBSession.query(User).filter(User.id==deleted_user_id).one()
        db.DBSession.delete(user_i)
    except NoResultFound:
        raise ResourceNotFoundError("User (user_id=%s) does not exist"%(deleted_user_id))


    return 'OK'

@required_perms("get_user")
def get_users_activity(**kwargs):
    """
        Get when each user registered and when they last logged in, to find accounts that are no longer used.
        returns:
            list of JSONObject (id, username, display_name, cr_date, last_login). last_login is None for a user
            who has never logged in.
    """
    rs = db.DBSession.query(User.id, User.username, User.display_name, User.cr_date, User.last_login).all()

    return [JSONObject({'id': r.id,
                        'username': r.username,
                        'display_name': r.display_name,
                        'cr_date': r.cr_date,
                        'last_login': r.last_login}) for r in rs]

@required_perms("get_user")
def count_resources_created_by_users(user_ids, **kwargs):
    """
        Count the projects and networks each of the given users created, whatever their status.
        args:
            user_ids (list): ids of the users
        returns:
            list of JSONObject (user_id, projects, networks), one for every id given
    """
    counts = dict((uid, {'user_id': uid, 'projects': 0, 'networks': 0}) for uid in user_ids)

    #Chunked so the IN list stays under sqlite's limit on variables
    for key, model in (('projects', Project), ('networks', Network)):
        for start in range(0, len(counts), 500):
            chunk = list(counts)[start:start + 500]
            rs = db.DBSession.query(model.created_by, func.count(model.id))\
                             .filter(model.created_by.in_(chunk))\
                             .group_by(model.created_by).all()
            for uid, n in rs:
                counts[uid][key] = n

    return [JSONObject(c) for c in counts.values()]

#Rows in these tables describe the user rather than something the user made, so they are deleted, not handed on.
#A table with 'session' in its name is treated the same way: a session handed to another user would log in as them.
_USER_ONLY_TABLES = ('tRoleUser',)

def _references_to_user():
    """
        Every (table, column) in the schema with a foreign key to tUser.id, read from the model metadata so that a table
        added later is covered rather than silently left pointing at a deleted user.
    """
    user_table = User.__table__
    refs = []
    for table in User.metadata.sorted_tables:
        if table is user_table:
            continue
        for fk in table.foreign_keys:
            if fk.column.table is user_table and fk.column.name == 'id':
                refs.append((table, fk.parent))
    return refs

def _free_project_names(deleted_user_id, new_owner_id):
    """
        tProject is unique on (name, created_by, status) and every new user starts with a project of the same name, so
        two users' projects collide once they have the same owner. Suffix the names that would.
    """
    max_len = Project.__table__.c.name.type.length or 200
    taken = set((name, status) for name, status in
                db.DBSession.query(Project.name, Project.status).filter(Project.created_by == new_owner_id))
    for proj_i in db.DBSession.query(Project).filter(Project.created_by == deleted_user_id).all():
        if (proj_i.name, proj_i.status) in taken:
            suffix = " [former user %s, #%s]" % (deleted_user_id, proj_i.id)
            proj_i.name = proj_i.name[:max_len - len(suffix)] + suffix
        taken.add((proj_i.name, proj_i.status))
    db.DBSession.flush()

@required_perms("edit_user")
def reassign_and_delete_user(deleted_user_id, new_owner_id, **kwargs):
    """
        Delete a user, handing everything they created or own to another user.
        Rows that name the user as creator, updater or owner (projects, networks, scenarios, datasets, notes, rules and
        the ownership rows) now name new_owner_id. Rows that only describe the user (their roles, their sessions) are
        deleted. Where new_owner_id already owns the same thing, the deleted user's ownership row is dropped.
        Nothing is committed: the caller commits, or rolls back to leave the user as it was.
        args:
            deleted_user_id (int): the user to delete
            new_owner_id (int): the user who takes over their data
        returns:
            dict of '<table>.<column>' to the number of rows moved or deleted, for the columns where there were any
        raises:
            ResourceNotFoundError if either user does not exist
            HydraError if both ids are the same
    """
    if deleted_user_id == new_owner_id:
        raise HydraError("A user cannot hand their data to themselves (user_id=%s)" % deleted_user_id)

    _get_user(deleted_user_id)
    _get_user(new_owner_id)

    prep = db.DBSession.get_bind().dialect.identifier_preparer
    summary = {}

    _free_project_names(deleted_user_id, new_owner_id)

    for table, column in _references_to_user():
        t, c = prep.quote(table.name), prep.quote(column.name)
        params = {'old': deleted_user_id, 'new': new_owner_id}

        if table.name in _USER_ONLY_TABLES or 'session' in table.name.lower():
            n = db.DBSession.execute(text("DELETE FROM %s WHERE %s = :old" % (t, c)), params).rowcount

        elif column.primary_key:
            #An ownership row (user, thing). Moved to the new owner unless they already have one for the same thing.
            #Row by row because the key is composite.
            others = [pk for pk in table.primary_key.columns if pk is not column]
            where = ' AND '.join('%s = :k%d' % (prep.quote(o.name), i) for i, o in enumerate(others))
            n = 0
            rows = db.DBSession.execute(text("SELECT %s FROM %s WHERE %s = :old"
                                             % (', '.join(prep.quote(o.name) for o in others), t, c)), params).fetchall()
            for row in rows:
                keys = dict(('k%d' % i, v) for i, v in enumerate(row))
                clash = db.DBSession.execute(text("SELECT 1 FROM %s WHERE %s = :new AND %s" % (t, c, where)),
                                             dict(keys, new=new_owner_id)).first()
                if clash:
                    db.DBSession.execute(text("DELETE FROM %s WHERE %s = :old AND %s" % (t, c, where)),
                                         dict(keys, old=deleted_user_id))
                else:
                    db.DBSession.execute(text("UPDATE %s SET %s = :new WHERE %s = :old AND %s" % (t, c, c, where)),
                                         dict(keys, old=deleted_user_id, new=new_owner_id))
                n += 1

        else:
            #Plain SQL rather than the ORM, so the updated_by / updated_at hooks do not record this as an edit
            n = db.DBSession.execute(text("UPDATE %s SET %s = :new WHERE %s = :old" % (t, c, c)), params).rowcount

        if n:
            summary['%s.%s' % (table.name, column.name)] = n

    db.DBSession.execute(User.__table__.delete().where(User.__table__.c.id == deleted_user_id))
    db.DBSession.flush()
    db.DBSession.expire_all()

    log.info("Deleted user %s, data handed to user %s: %s", deleted_user_id, new_owner_id, summary)

    return summary

def _failed_login_count(username):
    """
        Internal: the failed login count for a user, -1 if the user does not exist.
        Not permission checked, as it is used while authenticating, before any user is known.
    """
    try:
        user_i = db.DBSession.query(User).filter(User.username == username).one()
    except NoResultFound:
        """ Non-existent user should not raise """
        return -1

    if user_i.failed_logins is None:
        log.info("User failed login count is None. Defaulting to 0")
        return 0

    return user_i.failed_logins


@required_perms("get_user")
def get_failed_login_count(username, **kwargs):
    return _failed_login_count(username)


def _max_login_attempts():
    return int(config.get("security", "max_login_attempts", 0))


@required_perms("get_user")
def get_max_login_attempts(*args, **kwargs):
    """
        Get the max number of login attempts a user can have. This usually
        comes from config.
        NOTE:
         In the absence of max_login_attempts defined in config,
         a value of 0 will be returned and users will be unable to log
         in.
    """
    return _max_login_attempts()


@required_perms("get_user")
def get_remaining_login_attempts(username, **kwargs):
    """
        Get a user's remaininig login attempts by subtracting the number
        of failed login attempts from the number of allowed login attempts
        args:
            username(str): The username to lookup the user
        returns:
            The remaining number of login attempots
        raises:
            HydraError if the username does not exist
    """
    return _remaining_login_attempts(username)


def _remaining_login_attempts(username):
    max_login_attempts = _max_login_attempts()
    failed_attempts = _failed_login_count(username)

    log.info("Max login attempts: %s, Failed logins: %s", max_login_attempts, failed_attempts)

    return max_login_attempts - failed_attempts


@required_perms("edit_user")
def inc_failed_login_attempts(username, flush=True, **kwargs):
    """
        Increment a user's failed login count
        args:
            username(str): The username to lookup the user
            flush (bool, default=True):
                   A flag to indicate whether this should flush to the DB. This
                   exists as this function may be called as part of another function
                   which will do the flush later.
        returns:
            void
        raises:
            HydraError if the username does not exist
    """
    _increment_failed_logins(username, flush=flush)


def _increment_failed_logins(username, flush=True):
    """ Internal, not permission checked: used while authenticating """
    try:
        user_i = db.DBSession.query(User).filter(User.username == username).one()
    except NoResultFound:
        raise HydraLoginUserNotFound("User '{}' does not exist".format(username))

    if user_i.failed_logins is not None:
        user_i.failed_logins = user_i.failed_logins + 1
    else:
        user_i.failed_logins = 1

    log.info("[ inc_failed_login_attempts ] User {} has currently {} failed logins".format(username, user_i.failed_logins))
    if flush is True:
        db.DBSession.flush()


@required_perms("edit_user")
def reset_failed_logins(username, flush=True, **kwargs):
    """
        Reset a user's failed login count to 0
        args:
            username (str): The username to lookup the user
            flush (bool, default=True):
                   A flag to indicate whether this should flush to the DB. This
                   exists as this function may be called as part of another function
                   which will do the flush later.
        returns:
            void
        raises:
            HydraError if the username does not exist
    """
    try:
        user_i = db.DBSession.query(User).filter(User.username == username).one()
    except NoResultFound:
        # raise HydraError(username)
        raise HydraLoginUserNotFound("User '{}' does not exist".format(username))

    user_i.failed_logins = 0

    if flush is True:
        db.DBSession.flush()


@required_perms("add_role")
def add_role(role,**kwargs):
    """
        Add a new role
    """
    role_i = Role(name=role.name, code=role.code)
    db.DBSession.add(role_i)
    db.DBSession.flush()

    return role_i

@required_perms("edit_role")
def delete_role(role_id,**kwargs):
    """
        Delete a role
    """
    try:
        role_i = db.DBSession.query(Role).filter(Role.id==role_id).one()
        db.DBSession.delete(role_i)
    except InvalidRequestError:
        raise ResourceNotFoundError("Role (role_id=%s) does not exist"%(role_id))

    return 'OK'

@required_perms("add_perm")
def add_perm(perm,**kwargs):
    """
        Add a permission
    """
    perm_i = Perm(name=perm.name, code=perm.code)
    db.DBSession.add(perm_i)
    db.DBSession.flush()

    return perm_i

@required_perms("edit_perm")
def delete_perm(perm_id,**kwargs):
    """
        Delete a permission
    """

    try:
        perm_i = db.DBSession.query(Perm).filter(Perm.id==perm_id).one()
        db.DBSession.delete(perm_i)
    except InvalidRequestError:
        raise ResourceNotFoundError("Permission (id=%s) does not exist"%(perm_id))

    return 'OK'


@required_perms("edit_user")
def set_user_role(new_user_id, role_id, **kwargs):
    """
        Apply `role_id` to `new_user_id`

        Note this function returns the `Role` instance associated with `role_id`
    """
    try:
        _get_user(new_user_id)
        role_i = _get_role(role_id)
        roleuser_i = RoleUser(user_id=new_user_id, role_id=role_id)
        role_i.roleusers.append(roleuser_i)
        db.DBSession.flush()
    except Exception as e: # Will occur if the foreign keys do not exist
        log.exception(e)
        raise ResourceNotFoundError("User or Role does not exist")

    return role_i

@required_perms("edit_user")
def delete_user_role(deleted_user_id, role_id,**kwargs):
    """
        Remove a user from a role
    """
    try:
        _get_user(deleted_user_id)
        _get_role(role_id)
        roleuser_i = db.DBSession.query(RoleUser).filter(RoleUser.user_id==deleted_user_id, RoleUser.role_id==role_id).one()
        db.DBSession.delete(roleuser_i)
    except NoResultFound:
        raise ResourceNotFoundError("User Role does not exist")

    return 'OK'

@required_perms("edit_role")
def set_role_perm(role_id, perm_id,**kwargs):
    """
        Insert a permission into a role
    """

    _get_perm(perm_id)
    role_i = _get_role(role_id)
    roleperm_i = RolePerm(role_id=role_id, perm_id=perm_id)

    role_i.roleperms.append(roleperm_i)

    db.DBSession.flush()

    return role_i


@required_perms("edit_role")
def delete_role_perm(role_id, perm_id,**kwargs):
    """
        Remove a permission from a role
    """
    _get_perm(perm_id)
    _get_role(role_id)

    try:
        roleperm_i = db.DBSession.query(RolePerm).filter(RolePerm.role_id==role_id, RolePerm.perm_id==perm_id).one()
        db.DBSession.delete(roleperm_i)
    except NoResultFound:
        raise ResourceNotFoundError("Role Perm does not exist")

    return 'OK'

@required_perms("edit_role")
def update_role(role,**kwargs):
    """
        Update the role.
        Used to add permissions and users to a role.
    """
    try:
        role_i = db.DBSession.query(Role).filter(Role.id==role.id).one()
        role_i.name = role.name
        role_i.code = role.code
    except NoResultFound:
        raise ResourceNotFoundError("Role (role_id=%s) does not exist"%(role.id))

    for perm in role.permissions:
        _get_perm(perm.id)
        roleperm_i = RolePerm(role_id=role.id,
                              perm_id=perm.id
                              )

        db.DBSession.add(roleperm_i)

    for user in role.users:
        _get_user(user.id)
        roleuser_i = RoleUser(user_id=user.id,
                                         perm_id=perm.id
                                        )

        db.DBSession.add(roleuser_i)

    db.DBSession.flush()
    return role_i


def _parse_id_filter(filter_value):
    """
        Turn an id filter into a list of ints. Accepts an int, a list/tuple of ints, or a
        string of comma separated ints, optionally wrapped in [] or (), e.g. "5", "1,2,3", "[1, 2]".
        Nothing is evaluated. Anything else raises HydraError.
    """
    if isinstance(filter_value, bool):
        raise HydraError("Invalid id filter: %r" % (filter_value,))
    if isinstance(filter_value, int):
        return [filter_value]
    if isinstance(filter_value, (list, tuple)):
        items = list(filter_value)
    elif isinstance(filter_value, str):
        items = [i for i in filter_value.strip().strip("[]()").split(",") if i.strip() != ""]
    else:
        raise HydraError("Invalid id filter type: %s" % type(filter_value).__name__)

    ids = []
    for item in items:
        if isinstance(item, bool):
            raise HydraError("Invalid id in filter: %r" % (item,))
        try:
            ids.append(int(str(item).strip()))
        except (TypeError, ValueError):
            raise HydraError("Invalid id in filter: %r" % (item,))

    if len(ids) == 0:
        raise HydraError("Empty id filter")

    return ids

@required_perms("get_user")
def get_all_users(**kwargs):
    """
        Get the username & ID of all users.
        Use the the filter if it has been provided
        The filter has to be a list of values
    """
    users_qry = db.DBSession.query(User)

    filter_type = kwargs.get('filter_type')
    filter_value = kwargs.get('filter_value')

    if filter_type is not None:
        # Filtering the search of users
        if filter_type == "id":
            if filter_value is not None:
                log.info("[HB.users] Getting user by Filter ID : %s", filter_value)
                ids = _parse_id_filter(filter_value)
                if len(ids) == 1:
                    users_qry = users_qry.filter(User.id == ids[0])
                else:
                    users_qry = users_qry.filter(User.id.in_(ids))
        elif filter_type == "username":
            if isinstance(filter_value, str):
                # Trying to read a csv string
                log.info("[HB.users] Getting user by Filter Username : %s", filter_value)
                filter_value = filter_value.split(",")
                for i, em in enumerate(filter_value):
                    log.info("[HB.users] >>> Getting user by single Username : %s", em)
                    filter_value[i] = em.strip()
                if isinstance(filter_value, str):
                    users_qry = users_qry.filter(User.username == filter_value)
                else:
                    users_qry = users_qry.filter(User.username.in_(filter_value))
        else:
            raise Exception("Filter type '{}' not allowed".format(filter_type))

    else:
        log.info('[HB.users] Getting All Users')

    rs = users_qry.all()

    #In a 'get all' function, we only want to return basic info, not passwords,
    #login counts etc.
    basic_user_data = []

    for user in rs:
        basic_user_data.append(JSONObject({
            'id': user.id,
            'username': user.username,
            'display_name': user.display_name
        }))

    return basic_user_data

def get_all_perms(**kwargs):
    """
        Get all permissions
    """
    rs = db.DBSession.query(Perm).all()
    return rs

def get_all_roles(**kwargs):
    """
        Get all roles
    """
    rs = db.DBSession.query(Role).all()
    return rs

def get_role(role_id,**kwargs):
    """
        Get a role by its ID.
    """
    try:
        role = db.DBSession.query(Role).filter(Role.id==role_id).one()
        return role
    except NoResultFound:
        raise HydraError("Role not found (role_id={})".format(role_id))

@required_perms("get_user")
def get_user_roles(uid,**kwargs):
    """
        Get the roles for a user.
        @param user_id
    """
    try:
        user_roles = db.DBSession.query(Role).filter(Role.id==RoleUser.role_id,
                                                  RoleUser.user_id==uid).all()
        return user_roles
    except NoResultFound:
        raise HydraError("Roles not found for user (user_id={})".format(uid))

@required_perms("get_user")
def get_user_permissions(uid, **kwargs):
    """
        Get the roles for a user.
        @param user_id
    """
    try:
        _get_user(uid)

        user_perms = db.DBSession.query(Perm).filter(Perm.id==RolePerm.perm_id,
                                                  RolePerm.role_id==Role.id,
                                                  Role.id==RoleUser.role_id,
                                                  RoleUser.user_id==uid).all()
        return user_perms
    except:
        raise HydraError("Permissions not found for user (user_id={})".format(uid))

@required_perms("get_role")
def get_role_by_code(role_code,**kwargs):
    """
        Get a role by its code
    """
    try:
        role = db.DBSession.query(Role).filter(Role.code==role_code).one()
        return role
    except NoResultFound:
        raise ResourceNotFoundError("Role not found (role_code={})".format(role_code))


@required_perms("get_perm")
def get_perm(perm_id,**kwargs):
    """
        Get all permissions
    """

    try:
        perm = db.DBSession.query(Perm).filter(Perm.id==perm_id).one()
        return perm
    except NoResultFound:
        raise ResourceNotFoundError("Permission not found (perm_id={})".format(perm_id))

@required_perms("get_perm")
def get_perm_by_code(perm_code,**kwargs):
    """
        Get a permission by its code
    """

    try:
        perm = db.DBSession.query(Perm).filter(Perm.code==perm_code).one()
        return perm
    except NoResultFound:
        raise ResourceNotFoundError("Permission not found (perm_code={})".format(perm_code))
