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

import hydra_base
from hydra_base.exceptions import HydraError
from hydra_base.lib.objects import JSONObject
import datetime
import bcrypt
import pytest


@pytest.fixture
def user_json_object():
    user = JSONObject(dict(
        username="test_user @ %s" % (datetime.datetime.now()),
        password="test_user_password",
        display_name="Tom"
    ))
    return user


@pytest.fixture
def role_json_object():
    role = JSONObject(dict(
        name="Test Role",
        code="test_role @ %s" % (datetime.datetime.now())
    ))
    return role


@pytest.fixture
def perm_json_object():
    perm = JSONObject(dict(
        name="Test Perm",
        code="test_perm @ %s" % (datetime.datetime.now())
    ))
    return perm


class TestUser:
    """ A collection of tests of the User part of the DB.
    """

    def test_add_user(self, client, user_json_object):
        """ Test adding a new user to the DB """
        user = user_json_object  # Convenience renaming

        new_user = client.add_user(user)
        assert new_user.username == user.username, "Usernames are not the same!"
        #convert pwd to bytes if it's not bytes
        #Add user returns the password *hash*, not the plain-text password
        pwd_hash = new_user.password if isinstance(new_user.password, bytes) else new_user.password.encode('utf-8')
        assert bcrypt.checkpw(user.password.encode('utf-8'), pwd_hash)
        assert new_user.display_name == user.display_name

        new_user.display_name = 'Tom Update'

        updated_user = client.update_user_display_name(new_user)

        assert updated_user.display_name == new_user.display_name

        delete_result = client.delete_user(new_user.id)

        assert delete_result == 'OK', "User was not removed!"

    def test_update_user_password(self, client, user_json_object):
        """ Test changing a user's password """
        user = user_json_object

        new_user = client.add_user(user)

        # TODO create a new session here
        new_password = 'new_test_user_password'
        new_user = client.update_user_password(new_user.id, new_password)
        pwd = new_user.password
        pwd_hash = pwd if isinstance(pwd, bytes) else pwd.encode('utf-8')

        assert bcrypt.checkpw(new_password.encode('utf-8'), pwd_hash)

    def test_add_role(self, client, role_json_object):
        """ Test adding a new role """
        role = role_json_object
        new_role = client.add_role(role)

        assert new_role.id is not None, "Role does not have an ID!"
        assert new_role.name == role.name, "Role are not the same!"

        delete_result = client.delete_role(new_role.id)

        assert delete_result == 'OK', "Role was not removed!"

    def test_add_perm(self, client, perm_json_object):
        """ Test adding a new permission """
        perm = perm_json_object

        new_perm = client.add_perm(perm)

        assert new_perm.id is not None, "Perm does not have an ID!"
        assert new_perm.name == perm.name, "Perm are not the same!"

        delete_result = client.delete_perm(new_perm.id)

        assert delete_result == 'OK', "perm was not removed!"

    def test_set_user_role(self, client, user_json_object, role_json_object):
        """ Test assigning a role to a user """
        # Rename for convenience during test
        user = user_json_object
        role = role_json_object

        # Add the user and the role
        new_user = client.add_user(user)
        new_role = client.add_role(role)

        # Apply role to the user
        # NB `set_user_role` returns a `Role` instance not a `RoleUser` instance
        role_with_users = client.set_user_role(new_user.id, new_role.id)

        assert role_with_users is not None, "Role user was not set correctly"
        assert role_with_users.roleusers[0].user_id == new_user.id, "User was not added to role correctly."

        delete_result = client.delete_user_role(new_user.id, new_role.id)

        assert delete_result == 'OK', "Role User was not removed!"

        delete_result = client.delete_user(new_user.id)

        assert delete_result == 'OK', "Role User was not removed!"

    def test_set_role_perm(self, client, role_json_object, perm_json_object):
        """ Test assigning a perm to a user """
        # Rename for convenience during testing
        role = role_json_object
        perm = perm_json_object

        # Add the role and perm
        new_role = client.add_role(role)
        new_perm = client.add_perm(perm)

        role_with_perms = client.set_role_perm(new_role.id, new_perm.id)

        assert role_with_perms is not None, "Role perm was not set correctly"
        assert role_with_perms.roleperms[0].perm_id == new_perm.id, "Perm was not added to role correctly."

        delete_result = client.delete_role_perm(new_role.id, new_perm.id)

        assert delete_result == 'OK', "Role Perm was not removed!"

        delete_result = client.delete_perm(new_perm.id)

        assert delete_result == 'OK', "Role Perm was not removed!"

    @pytest.mark.local_only  # RPC not exposed by hydra-server

    def test_get_users_like(self, client):

        all_users = client.get_all_users()
        matching_users = []
        for u in all_users:
            if u.username.lower().find('user') >= 0:
                matching_users.append(u.username)

        partial_name_a = 'erA' # UserA

        similar_users_a = client.get_users_like(partial_name_a)

        assert len(similar_users_a) == 1

        partial_name_b = 'User'

        similar_users_b = client.get_users_like(partial_name_b)

        assert len(similar_users_b) == len(matching_users)

    @pytest.mark.local_only  # RPC not exposed by hydra-server

    def test_get_usernames_like(self, client):

        all_users = client.get_all_users()
        matching_users = []
        for u in all_users:
            if u.username.lower().find('user') >= 0:
                matching_users.append(u.username)

        partial_name_a = 'erA' # UserA

        similar_users_a = client.get_usernames_like(partial_name_a)

        assert len(similar_users_a) == 1

        partial_name_b = 'User'

        similar_users_b = client.get_usernames_like(partial_name_b)

        assert len(similar_users_b) == len(matching_users)


    def test_get_users(self, client, user_json_object):
        """ Test fetching all the users """

        # These are the users added for the tests.
        existing_users = {1: 'root', 2: 'UserA', 3: 'UserB', 4: 'UserC'}

        # Add one user
        client.add_user(user_json_object)
        # There should always be a root user
        users = client.get_all_users()
        assert len(users) >= 4
        assert set(existing_users.values()).issubset(set([u.username for u in users]))

    def test_get_username(self, client, user_json_object):
        """ Test retrieving a username """
        # Add one user
        client.add_user(user_json_object)
        username = client.get_username(1)
        assert username == 'root'

    def test_get_perms(self, client):
        """ Test fetching all the perms """
        perms = client.get_all_perms()
        assert len(perms) >= 19

        check_perm = perms[0]

        single_perm = client.get_perm(check_perm.id)

        assert single_perm.id == check_perm.id
        assert single_perm.code == check_perm.code
        assert single_perm.name == check_perm.name

        # Check invalid ID raises an error
        with pytest.raises(HydraError):
            client.get_perm(99999)

    def test_get_roles(self, client):
        roles = client.get_all_roles()
        assert len(roles) >= 6

        role_codes = set([r.code for r in roles])
        core_set = set(['admin', 'dev', 'modeller', 'manager', 'grad', 'decision'])
        assert core_set.issubset(role_codes)
        for r in roles:
            if r.code == 'admin':
                assert len(r.roleperms) >= 10
                check_role = r

        single_role = client.get_role(check_role.id)
        assert check_role.id == single_role.id
        assert check_role.code == single_role.code
        assert check_role.name == single_role.name
        assert len(check_role.roleperms) == len(single_role.roleperms)

        # Check invalid ID raises an error
        with pytest.raises(HydraError):
            client.get_role(99999)

    def test_get_user_roles(self, client):
        roles = client.get_user_roles(1)
        assert len(roles) == 1
        assert roles[0].code == 'admin'

    def test_get_user_permissions(self, client):
        permissions = client.get_user_permissions(1)

        role = client.get_role_by_code('admin')

        assert len(permissions) == len(role.roleperms)

    def test_user_has_failed_login_count(self, client, user_json_object):
        user = client.add_user(user_json_object)
        failed_logins = client.get_failed_login_count(user.username)

    def test_max_login_attempts_defined(self, client, user_json_object):
        user = client.add_user(user_json_object)
        max_attempts = client.get_max_login_attempts()
        assert max_attempts is not None

    def test_user_has_remaining_login_attempts(self, client, user_json_object):
        user = client.add_user(user_json_object)
        remaining_attempts = client.get_remaining_login_attempts(user.username)

    def test_inc_user_failed_logins(self, client, user_json_object):
        user = client.add_user(user_json_object)

        initial_failed_logins = client.get_failed_login_count(user.username)
        client.inc_failed_login_attempts(user.username)
        final_failed_logins = client.get_failed_login_count(user.username)

        assert final_failed_logins == initial_failed_logins + 1

    def test_reset_user_failed_logins(self, client, user_json_object):
        user = client.add_user(user_json_object)

        client.inc_failed_login_attempts(user.username)
        client.reset_failed_logins(user.username)
        failed_logins = client.get_failed_login_count(user.username)

        assert failed_logins == 0

    def test_login_count_totals(self, client, user_json_object):
        user = client.add_user(user_json_object)

        client.inc_failed_login_attempts(user.username)
        failed_logins = client.get_failed_login_count(user.username)
        remaining_attempts = client.get_remaining_login_attempts(user.username)
        max_attempts = client.get_max_login_attempts()

        assert max_attempts == failed_logins + remaining_attempts


@pytest.mark.local_only  # filter arguments are not part of the remote API


class TestGetAllUsersFilter:
    """ The id filter is parsed, never evaluated """

    @staticmethod
    def _names(users):
        return sorted(u.username for u in users)

    def test_filter_by_single_id(self, client):
        users = client.get_all_users(filter_type="id", filter_value=str(pytest.user_a.id))
        assert self._names(users) == [pytest.user_a.username]

    @pytest.mark.parametrize("fmt", ["{a},{b}", "[{a}, {b}]", "({a},{b})", " {a} , {b} "])
    def test_filter_by_several_ids(self, client, fmt):
        value = fmt.format(a=pytest.user_a.id, b=pytest.user_b.id)
        users = client.get_all_users(filter_type="id", filter_value=value)
        assert self._names(users) == sorted([pytest.user_a.username, pytest.user_b.username])

    def test_filter_by_id_list(self, client):
        users = client.get_all_users(filter_type="id", filter_value=[pytest.user_a.id, pytest.user_b.id])
        assert self._names(users) == sorted([pytest.user_a.username, pytest.user_b.username])

    @pytest.mark.parametrize("value", ["abc", "1;2", "1,,x", "[]", "", "None", "True", "1.5"])
    def test_invalid_id_filter_is_rejected(self, client, value):
        with pytest.raises(HydraError):
            client.get_all_users(filter_type="id", filter_value=value)

    def test_id_filter_is_not_evaluated(self, client, tmp_path):
        """ A python expression in the filter must be rejected and must not run """
        marker = tmp_path / "must_not_exist"
        expr = "__import__('pathlib').Path(%r).write_text('x')" % str(marker)
        with pytest.raises(HydraError):
            client.get_all_users(filter_type="id", filter_value=expr)
        assert not marker.exists()

    def test_unknown_filter_type_is_rejected(self, client):
        with pytest.raises(Exception):
            client.get_all_users(filter_type="other", filter_value="1")

    def test_user_without_permission_is_denied(self, client):
        no_role = JSONObject(client.add_user(JSONObject(dict(
            username="NoRoleLister", password="password", display_name="no role"))))
        client.user_id = no_role.id
        try:
            with pytest.raises(HydraError):
                client.get_all_users()
        finally:
            client.user_id = pytest.root_user_id


class TestReassignAndDeleteUser:
    """ Deleting a user hands what they created or own to another user, and leaves nothing pointing at them """

    @staticmethod
    def _user(client, prefix):
        return client.testutils.create_user("%s %s" % (prefix, datetime.datetime.now().timestamp()))

    @staticmethod
    def _project(client, owner, name):
        """ Add a project while acting as `owner`, then go back to root """
        client.user_id = owner.id
        try:
            return JSONObject(client.add_project(JSONObject(dict(name=name, description="x"))))
        finally:
            client.user_id = pytest.root_user_id

    def test_get_users_activity(self, client):
        user = self._user(client, "activity")
        rows = {u.id: u for u in client.get_users_activity()}
        assert user.id in rows
        assert rows[user.id].username == user.username
        assert rows[user.id].cr_date is not None
        assert rows[user.id].last_login is None

    def test_count_resources_created_by_users(self, client):
        busy, idle = self._user(client, "busy"), self._user(client, "idle")
        self._project(client, busy, "Counted A")
        self._project(client, busy, "Counted B")

        counts = {c.user_id: c for c in client.count_resources_created_by_users([busy.id, idle.id])}

        assert (counts[busy.id].projects, counts[busy.id].networks) == (2, 0)
        assert (counts[idle.id].projects, counts[idle.id].networks) == (0, 0)

    def test_reassign_and_delete_user(self, client):
        gone, other, heir = self._user(client, "gone"), self._user(client, "other"), self._user(client, "heir")
        mine = self._project(client, gone, "Mine")
        theirs = self._project(client, other, "Theirs")
        client.user_id = gone.id
        client.share_project(mine.id, [other.username], 'N', 'N')
        client.user_id = other.id
        client.share_project(theirs.id, [gone.username], 'N', 'N')
        client.user_id = pytest.root_user_id

        summary = client.reassign_and_delete_user(gone.id, heir.id)

        assert client.get_user_by_name(gone.username) in (None, {})
        moved = JSONObject(client.get_project(mine.id))
        assert moved.created_by == heir.id
        assert JSONObject(client.get_project(theirs.id)).created_by == other.id        # not theirs to take
        assert sorted(o.user_id for o in moved.owners) == sorted([heir.id, other.id])  # the share to `other` survives
        assert gone.id not in [o.user_id for o in JSONObject(client.get_project(theirs.id)).owners]
        assert summary['tProject.created_by'] == 1

    def test_projects_of_the_same_name_do_not_collide_under_the_new_owner(self, client):
        a, b, heir = self._user(client, "a"), self._user(client, "b"), self._user(client, "heir")
        proj_a = self._project(client, a, "Default")
        proj_b = self._project(client, b, "Default")

        client.reassign_and_delete_user(a.id, heir.id)
        client.reassign_and_delete_user(b.id, heir.id)

        names = sorted(JSONObject(client.get_project(p.id)).name for p in (proj_a, proj_b))
        assert names[0] != names[1]
        assert all(n.startswith("Default") for n in names)

    def test_an_ownership_row_the_new_owner_already_has_is_dropped(self, client):
        gone, heir = self._user(client, "gone"), self._user(client, "heir")
        proj = self._project(client, gone, "Shared")
        client.user_id = gone.id
        client.share_project(proj.id, [heir.username], 'N', 'N')
        client.user_id = pytest.root_user_id

        client.reassign_and_delete_user(gone.id, heir.id)

        owners = [o.user_id for o in JSONObject(client.get_project(proj.id)).owners]
        assert owners == [heir.id]

    @pytest.mark.local_only  # reads the tables directly
    def test_the_users_roles_are_deleted_not_handed_on(self, client):
        from hydra_base import db
        from hydra_base.db.model import RoleUser
        #Different roles, so a role handed on rather than deleted could not be mistaken for one the heir already has
        gone = client.testutils.create_user("gone %s" % datetime.datetime.now().timestamp(), role='admin')
        heir = client.testutils.create_user("heir %s" % datetime.datetime.now().timestamp(), role='developer')
        heir_roles = db.DBSession.query(RoleUser).filter(RoleUser.user_id == heir.id).count()
        assert db.DBSession.query(RoleUser).filter(RoleUser.user_id == gone.id).count() == 1

        client.reassign_and_delete_user(gone.id, heir.id)

        assert db.DBSession.query(RoleUser).filter(RoleUser.user_id == gone.id).count() == 0
        assert db.DBSession.query(RoleUser).filter(RoleUser.user_id == heir.id).count() == heir_roles

    def test_a_user_cannot_hand_their_data_to_themselves(self, client):
        user = self._user(client, "self")
        with pytest.raises(HydraError):
            client.reassign_and_delete_user(user.id, user.id)
        assert client.get_user_by_name(user.username) not in (None, {})

    def test_an_unknown_user_is_not_found(self, client):
        heir = self._user(client, "heir")
        with pytest.raises(HydraError):
            client.reassign_and_delete_user(99999999, heir.id)
        with pytest.raises(HydraError):
            client.reassign_and_delete_user(heir.id, 99999999)

    def test_user_without_permission_is_denied(self, client):
        victim, heir = self._user(client, "victim"), self._user(client, "heir")
        no_role = JSONObject(client.add_user(JSONObject(dict(
            username="NoRoleDeleter %s" % datetime.datetime.now().timestamp(), password="password", display_name="no role"))))
        client.user_id = no_role.id
        try:
            with pytest.raises(HydraError):
                client.reassign_and_delete_user(victim.id, heir.id)
        finally:
            client.user_id = pytest.root_user_id
        assert client.get_user_by_name(victim.username) not in (None, {})
