"""
OAuth bearer tokens (``hydra_base.server.bearer``): ``Authorization: Bearer <token>`` is checked with the
configured provider (RFC 7662 introspection) when it is not a live Hydra session.

The provider is replaced throughout, so no network is used. The first half tests the module; the second half
drives the routes against a throwaway SQLite database, never the configured one.
"""
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import config
from hydra_base.server import auth, bearer
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings


@pytest.fixture(autouse=True)
def oauth(monkeypatch):
    """The [oauth] settings in force; other sections are read from the real configuration."""
    bearer._cache.clear()
    settings = {'introspection_url': 'http://provider.test/introspect'}
    real_get = config.get

    def fake_get(section, option, default=None):
        if section == 'oauth':
            return settings.get(option, default)
        return real_get(section, option, default)

    monkeypatch.setattr(config, 'get', fake_get)
    yield settings
    bearer._cache.clear()


def provider(monkeypatch, response):
    calls = []

    def fake(token):
        calls.append(token)
        return response

    monkeypatch.setattr(bearer, '_introspect', fake)
    return calls


# ---- the module -------------------------------------------------------------

@pytest.mark.parametrize('value,expected', [
    ('Bearer abc', 'abc'), ('bearer abc', 'abc'), ('BEARER  abc ', 'abc'),
    ('Basic abc', None), ('Bearer', None), ('Bearer ', None), ('', None), (None, None),
])
def test_token_from_header(value, expected):
    assert bearer.token_from_header(value) == expected


def test_disabled_without_introspection_url(oauth, monkeypatch):
    oauth.clear()
    calls = provider(monkeypatch, {'active': True, 'username': 'a@b'})
    assert bearer.authenticate('Bearer abc') is None
    assert calls == []


def test_active_token_gives_username(monkeypatch):
    provider(monkeypatch, {'active': True, 'username': 'a@b'})
    assert bearer.username_for_token('t') == 'a@b'


def test_inactive_token_is_refused(monkeypatch):
    provider(monkeypatch, {'active': False})
    assert bearer.username_for_token('t') is None


def test_provider_unreachable_fails_closed(monkeypatch):
    provider(monkeypatch, None)
    assert bearer.username_for_token('t') is None


def test_active_answer_is_cached(monkeypatch):
    calls = provider(monkeypatch, {'active': True, 'username': 'a@b'})
    bearer.username_for_token('t')
    bearer.username_for_token('t')
    assert calls == ['t']


def test_inactive_answer_is_not_cached(monkeypatch):
    calls = provider(monkeypatch, {'active': False})
    bearer.username_for_token('t')
    bearer.username_for_token('t')
    assert calls == ['t', 't']


def test_expiry_caps_the_cache(monkeypatch):
    calls = provider(monkeypatch, {'active': True, 'username': 'a@b', 'exp': time.time() - 5})
    assert bearer.username_for_token('t') == 'a@b'  #answered, but already expired: not cached
    bearer.username_for_token('t')
    assert len(calls) == 2


def test_required_scope(oauth, monkeypatch):
    oauth['required_scope'] = 'hydra'
    provider(monkeypatch, {'active': True, 'username': 'a@b', 'scope': 'profile'})
    assert bearer.username_for_token('t') is None
    bearer._cache.clear()
    provider(monkeypatch, {'active': True, 'username': 'a@b', 'scope': 'profile hydra'})
    assert bearer.username_for_token('t') == 'a@b'


def test_username_field(oauth, monkeypatch):
    oauth['username_field'] = 'email'
    provider(monkeypatch, {'active': True, 'email': 'e@x'})
    assert bearer.username_for_token('t') == 'e@x'


# ---- the routes -------------------------------------------------------------

@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/bearer_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url, login_max_failures=0, admin_ui=True))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


@pytest.fixture
def anon(app):
    return TestClient(app)


def legacy(client, token=None, cookie=None):
    headers = {'Authorization': 'Bearer %s' % token} if token else {}
    cookies = {auth.COOKIE_NAME: cookie} if cookie else {}
    return client.post('/json', json={'get_projects': {}}, headers=headers, cookies=cookies)


def api(client, token=None):
    headers = {'Authorization': 'Bearer %s' % token} if token else {}
    return client.post('/api/get_projects', json={'uid': 1}, headers=headers)  #/api has no legacy default for uid


@pytest.mark.parametrize('call', [legacy, api])
def test_a_valid_token_authenticates_the_request_it_maps_to_a_hydra_user(anon, monkeypatch, call):
    provider(monkeypatch, {'active': True, 'username': 'root'})
    assert call(anon, 'oauth-token').status_code == 200


@pytest.mark.parametrize('call', [legacy, api])
def test_a_token_for_someone_who_is_not_a_hydra_user_is_refused(anon, monkeypatch, call):
    provider(monkeypatch, {'active': True, 'username': 'nobody@example.org'})
    assert call(anon, 'oauth-token').status_code == 401


@pytest.mark.parametrize('call', [legacy, api])
def test_an_inactive_token_is_refused(anon, monkeypatch, call):
    provider(monkeypatch, {'active': False})
    assert call(anon, 'oauth-token').status_code == 401


@pytest.mark.parametrize('call', [legacy, api])
def test_nothing_is_asked_of_the_provider_while_bearer_auth_is_off(anon, oauth, monkeypatch, call):
    oauth.clear()
    calls = provider(monkeypatch, {'active': True, 'username': 'root'})
    assert call(anon, 'oauth-token').status_code == 401
    assert calls == []


@pytest.mark.parametrize('call', [legacy, api])
def test_a_request_with_no_credentials_never_reaches_the_provider(anon, monkeypatch, call):
    calls = provider(monkeypatch, {'active': True, 'username': 'root'})
    assert call(anon).status_code == 401
    assert calls == []


def test_a_live_session_is_used_without_asking_the_provider(anon, monkeypatch):
    """On /api a session id may be sent as the bearer value; it is looked up first."""
    calls = provider(monkeypatch, {'active': False})
    session_id = anon.post('/api/login', json={'username': 'root', 'password': ''}).json()['session_id']
    anon.cookies.clear()
    assert api(anon, session_id).status_code == 200
    assert legacy(anon, cookie=session_id).status_code == 200
    assert calls == []


def test_a_session_cookie_wins_over_a_bearer_token_on_the_legacy_route(anon, monkeypatch):
    calls = provider(monkeypatch, {'active': False})
    session_id = anon.post('/api/login', json={'username': 'root', 'password': ''}).json()['session_id']
    anon.cookies.clear()
    assert legacy(anon, token='oauth-token', cookie=session_id).status_code == 200
    assert calls == []


def test_a_stale_cookie_falls_back_to_the_bearer_token(anon, monkeypatch):
    provider(monkeypatch, {'active': True, 'username': 'root'})
    assert legacy(anon, token='oauth-token', cookie='not-a-session').status_code == 200


def test_a_bearer_token_creates_no_session(anon, monkeypatch):
    provider(monkeypatch, {'active': True, 'username': 'root'})
    r = legacy(anon, 'oauth-token')
    assert r.status_code == 200
    assert auth.COOKIE_NAME not in r.cookies
    assert 'set-cookie' not in r.headers


def test_a_bearer_token_does_not_open_the_admin_pages(anon, monkeypatch):
    calls = provider(monkeypatch, {'active': True, 'username': 'root'})
    r = anon.get('/admin/', headers={'Authorization': 'Bearer oauth-token'}, follow_redirects=False)
    assert r.status_code in (301, 302, 303, 307, 401, 403)
    assert 'Dashboard' not in r.text
    assert calls == []
