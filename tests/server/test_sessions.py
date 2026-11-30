"""Session store (hydra_base.lib.service) and its use by the server."""
import datetime
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import db
from hydra_base.db.model import UserSession
from hydra_base.lib import service
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from hydra_base.server.transaction import request_transaction


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/sessions_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


def login():
    with request_transaction():
        return service.login('root', '')[1]


def lookup(token):
    with request_transaction():
        return service.get_session_user(token)


def row(token):
    with request_transaction():
        r = db.DBSession.query(UserSession).filter(UserSession.token_hash == service._hash(token)).first()
        return r and (r.last_seen, r.expires_at)


def edit(token, **fields):
    with request_transaction():
        r = db.DBSession.query(UserSession).filter(UserSession.token_hash == service._hash(token)).one()
        for k, v in fields.items():
            setattr(r, k, v)


def test_login_creates_an_unguessable_token_and_stores_only_its_hash(app):
    a, b = login(), login()
    assert a != b and len(a) >= 40
    with request_transaction():
        hashes = [r.token_hash for r in db.DBSession.query(UserSession).all()]
    assert service._hash(a) in hashes and a not in hashes
    assert lookup(a) == {'user_id': 1, 'username': 'root'}


@pytest.mark.parametrize('bad', [None, '', 'nope', 123, b'bytes', 'x' * 5000])
def test_unknown_session_ids_are_none(app, bad):
    assert lookup(bad) is None


def test_logout_revokes(app):
    t = login()
    with request_transaction():
        assert service.logout(t) == 'OK'
    assert lookup(t) is None
    with request_transaction():
        assert service.logout('never existed') == 'OK' and service.logout(None) == 'OK'


def test_absolute_expiry(app):
    t = login()
    assert row(t)[1] is not None
    edit(t, expires_at=datetime.datetime.utcnow() - datetime.timedelta(seconds=1))
    assert lookup(t) is None and row(t) is None  #and the dead row is removed


def test_idle_expiry(app):
    t = login()
    edit(t, last_seen=datetime.datetime.utcnow() - datetime.timedelta(hours=service.DEFAULT_IDLE_HOURS + 1))
    assert lookup(t) is None


def test_use_refreshes_last_seen_but_not_on_every_request(app):
    t = login()
    fresh = row(t)[0]
    assert lookup(t) and row(t)[0] == fresh  #inside the interval: no write
    old = datetime.datetime.utcnow() - datetime.timedelta(hours=1)
    edit(t, last_seen=old)
    assert lookup(t) and row(t)[0] > old


def test_limits_can_be_disabled(app, monkeypatch):
    from hydra_base import config
    real = config.get
    monkeypatch.setattr(config, 'get', lambda s, o, d=None: '0' if o.startswith('SESSION_') else real(s, o, d))
    t = login()
    assert row(t)[1] is None
    edit(t, last_seen=datetime.datetime.utcnow() - datetime.timedelta(days=3650))
    assert lookup(t)


def test_revoke_user_sessions_can_keep_one(app):
    keep, drop1, drop2 = login(), login(), login()
    with request_transaction():
        assert service.revoke_user_sessions(1, except_session_id=keep) >= 2
    assert lookup(keep) and lookup(drop1) is None and lookup(drop2) is None


def test_expired_rows_are_purged_on_login(app):
    t = login()
    edit(t, expires_at=datetime.datetime.utcnow() - datetime.timedelta(days=1))
    login()
    assert row(t) is None


def test_session_of_a_deleted_user_is_dead(app):
    with request_transaction():
        from hydra_base.db.model import User
        u = User(username='short lived', password=b'x')
        db.DBSession.add(u)
        db.DBSession.flush()
        uid = u.id
        db.DBSession.add(UserSession(token_hash=service._hash('ghost'), user_id=uid,
                                     cr_date=datetime.datetime.utcnow(), last_seen=datetime.datetime.utcnow()))
    assert lookup('ghost')['username'] == 'short lived'
    with request_transaction():
        db.DBSession.query(UserSession).filter(UserSession.user_id == uid).delete()
        db.DBSession.query(User).filter(User.id == uid).delete()
    assert lookup('ghost') is None


def test_server_rejects_expired_and_revoked_sessions(app):
    c = TestClient(app)
    token = c.post('/api/login', json={'username': 'root', 'password': ''}).json()['session_id']
    h = {'Authorization': 'Bearer ' + token}
    assert TestClient(app).post('/api/whoami', headers=h).status_code == 200
    edit(token, expires_at=datetime.datetime.utcnow() - datetime.timedelta(seconds=1))
    assert TestClient(app).post('/api/whoami', headers=h).status_code == 401
    assert TestClient(app).post('/json', json={'whoami': {}}, headers={'Cookie': 'beaker.session.id=' + token}).status_code == 401


def test_get_remote_session_only_accepts_live_sessions(app):
    token = login()
    c = TestClient(app)
    r = c.post('/json', json={'get_remote_session': {'session_id': token}})
    assert r.status_code == 200 and r.json() == {'user_id': 1}
    assert c.post('/json', json={'whoami': {}}).json()['id'] == 1  #the cookie was adopted
    assert c.post('/json', json={'get_remote_session': {'session_id': 'forged'}}).json() is None
    with request_transaction():
        service.logout(token)
    assert TestClient(app).post('/json', json={'get_remote_session': {'session_id': token}}).json() is None


def test_no_pickled_state_is_used():
    import sys
    assert 'beaker' not in sys.modules


def test_default_absolute_limit_is_seven_days(app):
    t = login()
    last_seen, expires = row(t)
    assert datetime.timedelta(hours=167) < expires - last_seen <= datetime.timedelta(hours=168, seconds=5)


def test_password_changes_and_user_deletion_end_sessions(app):
    from hydra_base.lib import users
    with request_transaction():
        u = users.add_user(hb.JSONObject({'username': 'sess victim', 'password': 'pw'}), user_id=1)
        uid = u.id
    def sess():
        with request_transaction():
            return service.login('sess victim', 'pw')[1]
    def sess2(_uid, pw):
        with request_transaction():
            return service.login('sess victim', pw)[1]
    own, other = sess(), sess()
    #a self-service change ends them, the current one included
    with request_transaction():
        users.update_user_password(uid, 'pw2', user_id=uid)
    assert lookup(own) is None and lookup(other) is None
    own, other = sess2(uid, 'pw2'), sess2(uid, 'pw2')
    #an administrator's reset ends them
    with request_transaction():
        users.update_user_password(uid, 'pw3', user_id=1)
    assert lookup(own) is None and lookup(other) is None
    with request_transaction():
        t = service.login('sess victim', 'pw3')[1]
    assert lookup(t)
    with request_transaction():
        users.delete_user(uid, user_id=1)
    assert lookup(t) is None


def test_create_session_for_an_authenticated_user(app):
    """ HWI creates the session itself once the second factor is verified; the server must accept it """
    with request_transaction():
        user_id, token = service.create_session(1, username='root')
    assert user_id == 1 and len(token) >= 40
    assert lookup(token) == {'user_id': 1, 'username': 'root'}
    with request_transaction():
        assert db.DBSession.query(UserSession).filter(UserSession.token_hash == service._hash(token)).count() == 1
        assert token not in [r.token_hash for r in db.DBSession.query(UserSession).all()]
    c = TestClient(app)
    assert c.post('/json', json={'get_remote_session': {'session_id': token}}).json() == {'user_id': 1}


def test_create_session_rejects_an_unknown_user(app):
    from hydra_base.exceptions import HydraError
    with pytest.raises(HydraError):
        with request_transaction():
            service.create_session(999999)


def test_create_session_is_not_on_the_wire(app):
    r = TestClient(app).post('/json', json={'create_session': {'user_id': 1}})
    assert r.status_code == 404
