"""Permission enforcement as ordinary users experience it through the server."""
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import db
from hydra_base.db.model import Role, RoleUser, User
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from hydra_base.server.transaction import request_transaction
from hydra_base.util import permissions


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/permhttp_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url, admin_ui=True))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    permissions.PERM_CACHE_TTL = 0
    from hydra_base.lib import users
    with request_transaction():
        for name, roles in (('dev user', ['developer']), ('other dev', ['developer']), ('no role', [])):
            u = users.add_user(hb.JSONObject({'username': name, 'password': 'pw'}), user_id=1)
            for code in roles:
                role = db.DBSession.query(Role).filter(Role.code == code).one()
                db.DBSession.add(RoleUser(user_id=u.id, role_id=role.id))
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


def client(app, name, password=None):
    c = TestClient(app)
    if password is None:
        password = 'pw' if name != 'root' else ''
    r = c.post('/api/login', json={'username': name, 'password': password})
    assert r.status_code == 200, (name, r.text)
    return c


def uid(app, name):
    with request_transaction():
        return db.DBSession.query(User).filter(User.username == name).one().id


def test_everyone_can_log_in_and_see_themselves_whatever_their_roles(app):
    for name in ('dev user', 'no role'):
        c = client(app, name)
        r = c.post('/api/whoami')
        assert r.status_code == 200 and r.json()['username'] == name


def test_ordinary_users_are_refused_administration(app):
    c = client(app, 'dev user')
    other = uid(app, 'other dev')
    for fn, args in (('delete_user', {'deleted_user_id': other}),
                     ('add_user', {'user': {'username': 'sneaky', 'password': 'x'}}),
                     ('update_user_password', {'new_pwd_user_id': other, 'new_password': 'hacked'}),
                     ('add_role', {'role': {'code': 'x', 'name': 'x'}}),
                     ('reset_failed_logins', {'username': 'other dev'}),
                     ('set_user_role', {'new_user_id': uid(app, 'dev user'), 'role_id': 1})):
        r = c.post('/api/' + fn, json=args)
        assert r.status_code == 403, (fn, r.status_code, r.text)
        assert r.json()['faultcode'] == 'Client.AuthorizationError'
    #nothing changed: the other user's password still works
    assert TestClient(app).post('/api/login', json={'username': 'other dev', 'password': 'pw'}).status_code == 200


def test_a_user_with_no_roles_is_refused_what_needs_a_permission(app):
    c = client(app, 'no role')
    assert c.post('/api/get_projects', json={'uid': uid(app, 'no role')}).status_code == 403
    assert c.post('/api/add_project', json={'project': {'name': 'x'}}).status_code == 403


def test_what_an_ordinary_user_needs_still_works(app):
    c = client(app, 'dev user')
    r = c.post('/api/add_project', json={'project': {'name': 'dev project'}})
    assert r.status_code == 200, r.text
    pid = r.json()['id']
    assert c.post('/api/get_project', json={'project_id': pid}).status_code == 200
    assert c.post('/api/get_user_by_name', json={'uname': 'other dev'}).status_code == 200
    assert c.post('/api/get_templates').status_code == 200
    assert c.post('/api/get_rule_type_definitions').status_code == 200


def test_users_can_change_their_own_password_and_name_but_not_others(app):
    c = client(app, 'other dev')
    me = uid(app, 'other dev')
    assert c.post('/api/update_user_password', json={'new_pwd_user_id': me, 'new_password': 'pw2'}).status_code == 200
    #the change ended the session; the new password logs in again
    assert c.post('/api/update_user_display_name', json={'user': {'id': me, 'display_name': 'x'}}).status_code == 401
    c = client(app, 'other dev', 'pw2')
    r = c.post('/api/update_user_display_name', json={'user': {'id': me, 'display_name': 'Me Myself'}})
    assert r.status_code == 200, r.text
    r = c.post('/api/update_user_display_name', json={'user': {'id': uid(app, 'dev user'), 'display_name': 'x'}})
    assert r.status_code == 403
    #restore for the other tests
    c.post('/api/update_user_password', json={'new_pwd_user_id': me, 'new_password': 'pw'})


def test_administrators_still_can(app):
    c = client(app, 'root')
    assert c.post('/api/get_user_by_name', json={'uname': 'dev user'}).status_code == 200
    assert c.post('/api/reset_failed_logins', json={'username': 'dev user'}).status_code == 200
    r = c.post('/api/update_user_password', json={'new_pwd_user_id': uid(app, 'no role'), 'new_password': 'pw'})
    assert r.status_code == 200


def test_the_admin_page_can_still_unlock_users(app):
    import re
    for _ in range(2):
        TestClient(app).post('/api/login', json={'username': 'no role', 'password': 'wrong'})
    c = TestClient(app, follow_redirects=False)
    assert c.post('/admin/login', data={'username': 'root', 'password': ''}).status_code == 303
    page = c.get('/admin/users').text
    token = re.search(r'name="csrf" value="(\w+)"', page).group(1)
    uid_ = re.search(r'action="/admin/users/unlock".*?name="user_id" value="(\d+)"', page, re.S).group(1)
    r = c.post('/admin/users/unlock', data={'user_id': uid_, 'csrf': token})
    assert r.status_code == 200 and 'Unlocked' in r.text
