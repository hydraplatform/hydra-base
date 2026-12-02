"""Login throttling, enumeration resistance, credential logging, start-up warnings (#331)."""
import logging
import tempfile
import time
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base.server import auth, ratelimit
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from hydra_base.server.ratelimit import FailureLimiter, client_address

SECRET = 'S3cretPassw0rd!xyz'


def make_app(**kw):
    url = 'sqlite:///%s/hardening_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url, **kw))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    return app


@pytest.fixture(scope='module')
def app():
    app = make_app(login_max_failures=3, login_window=60, admin_ui=True)
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


@pytest.fixture(autouse=True)
def fresh_limiter():
    ratelimit.login_limiter.reset()


def bad(client, path='/api/login', user='nobody'):
    if path == '/json':
        return client.post(path, json={'login': {'username': user, 'password': 'x'}})
    if path == '/admin/login':
        return client.post(path, data={'username': user, 'password': 'x'}, follow_redirects=False)
    return client.post(path, json={'username': user, 'password': 'x'})


# ---- the limiter itself ------------------------------------------------------

def test_limiter_counts_only_failures_inside_the_window():
    lim = FailureLimiter(max_failures=3, window=10)
    for t in (0, 1, 2):
        lim.check('a', now=t)
        lim.fail('a', now=t)
    with pytest.raises(Exception) as err:
        lim.check('a', now=3)
    assert err.value.retry_after == 8
    lim.check('b', now=3)  #other clients unaffected
    lim.check('a', now=10.5)  #the first failure has aged out


def test_limiter_is_bounded_and_can_be_disabled():
    lim = FailureLimiter(max_failures=1, window=1000)
    for i in range(ratelimit.MAX_CLIENTS + 50):
        lim.fail('c%d' % i, now=i)
    assert len(lim._failures) <= ratelimit.MAX_CLIENTS
    off = FailureLimiter(max_failures=0)
    for _ in range(100):
        off.fail('a')
    off.check('a')


def req(peer, xff=None):
    headers = {'x-forwarded-for': xff} if xff else {}
    return SimpleNamespace(client=SimpleNamespace(host=peer), headers=headers)


def test_client_address_cannot_be_spoofed_through_x_forwarded_for():
    assert client_address(req('10.0.0.1', '6.6.6.6'), 0) == '10.0.0.1'  #no proxy: ignore the header
    assert client_address(req('10.0.0.1', '6.6.6.6, 9.9.9.9'), 1) == '9.9.9.9'  #the proxy appended the real one
    assert client_address(req('10.0.0.1', 'forged, 9.9.9.9'), 1) == '9.9.9.9'  #leftmost is client-controlled
    assert client_address(req('10.0.0.1', '1.1.1.1, 2.2.2.2'), 2) == '1.1.1.1'
    assert client_address(req('10.0.0.1'), 1) == '10.0.0.1'  #header absent: fall back to the peer


# ---- through the server -------------------------------------------------------

@pytest.mark.parametrize('path', ['/api/login', '/json', '/admin/login'])
def test_repeated_failures_are_throttled_on_every_login_route(app, path):
    c = TestClient(app)
    for _ in range(3):
        assert bad(c, path).status_code in (401,)
    r = bad(c, path)
    assert r.status_code == 429
    if path != '/admin/login':
        assert r.json()['faultcode'] == 'Client.TooManyRequests'
        assert int(r.headers['retry-after']) > 0


def test_the_limit_is_shared_across_routes_and_refuses_even_correct_credentials(app):
    c = TestClient(app)
    bad(c, '/api/login'); bad(c, '/json'); bad(c, '/admin/login')
    r = c.post('/api/login', json={'username': 'root', 'password': ''})
    assert r.status_code == 429  #refused before the password is looked at
    assert 'set-cookie' not in r.headers


def test_a_successful_login_does_not_reset_the_count(app):
    c = TestClient(app)
    bad(c); bad(c)
    assert c.post('/api/login', json={'username': 'root', 'password': ''}).status_code == 200
    bad(c)
    assert bad(c).status_code == 429


# ---- enumeration, input handling, logging ------------------------------------

def test_unknown_and_locked_accounts_cost_the_same_as_a_wrong_password(app, monkeypatch):
    spent = []
    monkeypatch.setattr(auth, '_spend_password_time', lambda pw: spent.append(pw))
    c = TestClient(app)
    c.post('/api/login', json={'username': 'no such user', 'password': 'x'})
    assert spent == ['x']
    ratelimit.login_limiter.reset()
    from hydra_base.lib import users
    from hydra_base.server.transaction import request_transaction
    with request_transaction():
        users.add_user(hb.JSONObject({'username': 'locked one', 'password': 'pw'}), user_id=1)
    for _ in range(8):
        ratelimit.login_limiter.reset()
        c.post('/api/login', json={'username': 'locked one', 'password': 'wrong'})
    spent.clear(); ratelimit.login_limiter.reset()
    r = c.post('/api/login', json={'username': 'locked one', 'password': 'pw'})
    assert r.status_code == 401 and spent == ['pw']  #locked: same status, same body, same work
    assert r.json() == c.post('/api/login', json={'username': 'no such user', 'password': 'x'}).json()


@pytest.mark.parametrize('body', [{'username': 'root', 'password': 123}, {'username': 'root'},
                                  {'username': ['root'], 'password': ''}, {'username': 'x' * 5000, 'password': ''},
                                  {'username': '', 'password': ''}])
def test_malformed_logins_are_401_not_500(app, body):
    assert TestClient(app).post('/api/login', json=body).status_code == 401


def test_credentials_are_never_logged(app, caplog):
    caplog.set_level(logging.DEBUG)
    c = TestClient(app)
    for path in ('/api/login', '/json', '/admin/login'):
        ratelimit.login_limiter.reset()
        bad_body = {'username': 'root', 'password': SECRET}
        if path == '/json':
            c.post(path, json={'login': bad_body})
        elif path == '/admin/login':
            c.post(path, data=bad_body, follow_redirects=False)
        else:
            c.post(path, json=bad_body)
    ratelimit.login_limiter.reset()
    from hydra_base.lib import users
    from hydra_base.server.transaction import request_transaction
    with request_transaction():
        users.update_user_password(1, '', user_id=1)  #root's password stays empty
    assert SECRET not in caplog.text
    assert 'Failed login (wrong password)' in caplog.text  #but the failure itself is recorded


def test_failed_login_log_lines_cannot_be_forged(app, caplog):
    caplog.set_level(logging.WARNING)
    TestClient(app).post('/api/login', json={'username': 'a\nFake line: login OK', 'password': 'x'})
    assert all('\nFake line' not in r.getMessage() for r in caplog.records)


def test_start_up_warns_about_insecure_settings(caplog):
    caplog.set_level(logging.WARNING)
    from hydra_base.server.app import warn_about
    warn_about(Settings(cookie_secure=False, admin_ui=True))
    assert 'Secure' in caplog.text and 'admin UI' in caplog.text
    caplog.clear()
    warn_about(Settings(cookie_secure=True))
    assert 'Secure' not in caplog.text


#last: it connects the process to its own database, replacing the module's
def test_throttle_is_per_client_behind_proxies():
    app = make_app(login_max_failures=2, login_window=60, trusted_proxy_hops=1)
    try:
        c = TestClient(app)
        h = lambda ip: {'X-Forwarded-For': 'spoofed-%s, %s' % (time.time(), ip)}
        for _ in range(2):
            c.post('/api/login', json={'username': 'nobody', 'password': 'x'}, headers=h('1.1.1.1'))
        assert c.post('/api/login', json={'username': 'nobody', 'password': 'x'}, headers=h('1.1.1.1')).status_code == 429
        assert c.post('/api/login', json={'username': 'root', 'password': ''}, headers=h('2.2.2.2')).status_code == 200
    finally:
        hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)
