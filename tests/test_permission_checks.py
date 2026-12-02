"""
check_perm / check_role must deny. (They used to call ``query.all()`` and wait
for NoResultFound, which never comes, so every check passed.)
"""
import tempfile
import time

import pytest

import hydra_base as hb
from hydra_base import db
from hydra_base.db.model import Perm, Role, RolePerm, RoleUser, User
from hydra_base.exceptions import PermissionError
from hydra_base.util import permissions
from hydra_base.util.permissions import check_perm, check_role, required_perms, required_role
from hydra_base.server.transaction import request_transaction


@pytest.fixture(scope='module', autouse=True)
def database():
    url = 'sqlite:///%s/perm_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    hb.db.connect(url)
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.make_root_user()
    hb.db.commit_transaction()
    yield
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


@pytest.fixture(autouse=True)
def no_cache(monkeypatch):
    monkeypatch.setattr(permissions, 'PERM_CACHE_TTL', 0)
    permissions._perm_cache.__dict__.clear()


def make_user(name, *roles):
    with request_transaction():
        u = User(username=name, password=b'x')
        db.DBSession.add(u)
        db.DBSession.flush()
        for code in roles:
            role = db.DBSession.query(Role).filter(Role.code == code).one()
            db.DBSession.add(RoleUser(user_id=u.id, role_id=role.id))
        return u.id


def check(fn, *args):
    with request_transaction():
        return fn(*args)


def test_a_user_without_the_permission_is_denied():
    uid = make_user('no roles')
    with pytest.raises(PermissionError):
        check(check_perm, uid, 'add_user')


def test_a_user_whose_role_lacks_the_permission_is_denied():
    uid = make_user('a developer', 'developer')
    with pytest.raises(PermissionError):
        check(check_perm, uid, 'add_user')
    check(check_perm, uid, 'add_network')  #developers may do this


def test_admin_and_root_are_allowed():
    check(check_perm, 1, 'add_user')


def test_no_user_is_denied():
    for nobody in (None, 0, 99999):
        with pytest.raises(PermissionError):
            check(check_perm, nobody, 'get_project')


def test_unknown_permission_is_denied():
    with pytest.raises(PermissionError):
        check(check_perm, 1, 'no_such_permission')


def test_revoking_a_role_takes_effect_once_the_cache_expires():
    uid = make_user('temp dev', 'developer')
    check(check_perm, uid, 'add_network')
    with request_transaction():
        db.DBSession.query(RoleUser).filter(RoleUser.user_id == uid).delete()
    with pytest.raises(PermissionError):
        check(check_perm, uid, 'add_network')


def test_check_role():
    uid = make_user('role holder', 'developer')
    check(check_role, uid, 'developer')
    with pytest.raises(PermissionError):
        check(check_role, uid, 'admin')
    with pytest.raises(PermissionError):
        check(check_role, None, 'developer')
    with pytest.raises(PermissionError):
        check(check_role, uid, 'no_such_role')


def test_decorators_deny():
    @required_perms('add_user')
    def guarded(**kwargs):
        return 'ran'

    @required_role('admin')
    def admin_only(**kwargs):
        return 'ran'

    uid = make_user('decorated', 'developer')
    for fn in (guarded, admin_only):
        with pytest.raises(PermissionError):
            check(lambda: fn(user_id=uid))
        with pytest.raises(PermissionError):
            check(lambda: fn())  #no user at all
        assert check(lambda: fn(user_id=1)) == 'ran'


def test_audit_mode_logs_but_allows(monkeypatch, caplog):
    monkeypatch.setattr(permissions, '_permission_mode', lambda: 'warn')
    uid = make_user('audited', 'developer')
    check(check_perm, uid, 'add_user')  #does not raise
    assert 'WOULD DENY' in caplog.text and 'add_user' in caplog.text
