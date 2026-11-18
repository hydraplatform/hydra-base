"""Admin pages (hydra_base.server.admin)."""
import re
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import db
from hydra_base.server import metrics
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from hydra_base.server.transaction import request_transaction


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/admin_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url, admin_ui=True))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    from hydra_base.lib import users
    with request_transaction():
        users.add_user(hb.JSONObject({'username': 'plain user', 'password': 'pw'}), user_id=1)
        users.add_user(hb.JSONObject({'username': '<script>alert(1)</script>', 'password': 'pw'}), user_id=1)
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


def admin_client(app):
    c = TestClient(app, follow_redirects=False)
    r = c.post('/admin/login', data={'username': 'root', 'password': ''})
    assert r.status_code == 303 and r.headers['location'] == '/admin'
    return c


def csrf(html):
    return re.search(r'name="csrf" value="(\w+)"', html).group(1)


def test_off_by_default():
    app = create_app(Settings(db_url='sqlite://'), connect=False)
    assert TestClient(app).get('/admin').status_code == 404


def test_pages_require_an_administrator(app):
    c = TestClient(app, follow_redirects=False)
    for path in ('/admin', '/admin/api', '/admin/sessions', '/admin/users'):
        r = c.get(path)
        assert r.status_code == 303 and r.headers['location'] == '/admin/login'
    #a valid session of an ordinary user is not enough
    c.post('/api/login', json={'username': 'plain user', 'password': 'pw'})
    assert c.get('/admin').status_code == 303


def test_ordinary_users_cannot_log_in_to_admin(app):
    c = TestClient(app, follow_redirects=False)
    r = c.post('/admin/login', data={'username': 'plain user', 'password': 'pw'})
    assert r.status_code == 401 and 'set-cookie' not in r.headers
    assert c.post('/admin/login', data={'username': 'root', 'password': 'bad'}).status_code == 401
    #and the non-admin was not left holding a session
    assert c.get('/admin').status_code == 303


def test_pages_render_with_hardening_headers(app):
    c = admin_client(app)
    for path, text in (('/admin', 'Dashboard'), ('/admin/api', 'get_project'),
                       ('/admin/sessions', 'Sessions'), ('/admin/users', 'Users')):
        r = c.get(path)
        assert r.status_code == 200 and text in r.text, path
        assert "script-src" not in r.headers['content-security-policy']
        assert "default-src 'none'" in r.headers['content-security-policy']
        assert r.headers['cache-control'] == 'no-store' and '<script' not in r.text.replace('&lt;script', '')
    assert c.get('/admin/style.css').status_code == 200


def test_output_is_escaped(app):
    c = admin_client(app)
    text = c.get('/admin/users').text
    assert '<script>alert(1)</script>' not in text and '&lt;script&gt;alert(1)&lt;/script&gt;' in text


def test_changes_need_a_csrf_token(app):
    c = admin_client(app)
    page = c.get('/admin/sessions').text
    sid = re.search(r'name="id" value="(\w+)"', page).group(1)
    assert c.post('/admin/sessions/end', data={'id': sid}).status_code == 403
    assert c.post('/admin/sessions/end', data={'id': sid, 'csrf': 'forged'}).status_code == 403
    assert c.get('/admin').status_code == 200  #nothing was ended


def test_end_a_session(app):
    victim = TestClient(app)
    token = victim.post('/api/login', json={'username': 'plain user', 'password': 'pw'}).json()['session_id']
    assert victim.post('/api/whoami').status_code == 200
    c = admin_client(app)
    page = c.get('/admin/sessions').text
    r = c.post('/admin/sessions/end', data={'id': __import__('hashlib').sha256(token.encode()).hexdigest(),
                                            'csrf': csrf(page)})
    assert r.status_code == 200 and 'Ended 1 session' in r.text
    assert victim.post('/api/whoami').status_code == 401


def test_unlock_and_end_all_sessions_for_a_user(app):
    for _ in range(3):
        TestClient(app).post('/api/login', json={'username': 'plain user', 'password': 'wrong'})
    c = admin_client(app)
    page = c.get('/admin/users').text
    assert '3 failed' in page
    uid = re.search(r'action="/admin/users/unlock".*?name="user_id" value="(\d+)"', page, re.S).group(1)
    r = c.post('/admin/users/unlock', data={'user_id': uid, 'csrf': csrf(page)})
    assert r.status_code == 200 and 'Unlocked plain user' in r.text and '3 failed' not in r.text

    victim = TestClient(app)
    victim.post('/api/login', json={'username': 'plain user', 'password': 'pw'})
    page = c.get('/admin/users').text
    r = c.post('/admin/users/endsessions', data={'user_id': uid, 'csrf': csrf(page)})
    assert 'Ended' in r.text and victim.post('/api/whoami').status_code == 401


def test_admin_logout_ends_the_session(app):
    c = admin_client(app)
    page = c.get('/admin').text
    assert c.post('/admin/logout', data={'csrf': csrf(page)}).status_code == 303
    assert c.get('/admin').status_code == 303


def test_traffic_is_counted_by_route_and_function(app):
    metrics.reset()
    c = TestClient(app)
    c.post('/api/login', json={'username': 'root', 'password': ''})
    c.post('/api/whoami')
    c.post('/json', json={'whoami': {}})
    for i in range(5):
        c.post('/json', json={'invented_%d' % i: {}})
    calls = metrics.snapshot()['calls']
    assert calls[('api', 'whoami')][0] == 1 and calls[('legacy', 'whoami')][0] == 1
    assert calls[('legacy', '(unknown)')][0] == 5  #invented names do not grow the table
    assert not any(k[1].startswith('invented') for k in calls)
