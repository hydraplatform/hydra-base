"""The /api/<function> routes (hydra_base.server.routes)."""
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/api_routes_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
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


@pytest.fixture()
def anon(app):
    return TestClient(app)


@pytest.fixture()
def root(app):
    c = TestClient(app)
    r = c.post('/api/login', json={'username': 'root', 'password': ''})
    assert r.status_code == 200, r.text
    return c


def test_login_returns_a_session_usable_as_cookie_or_bearer(app, anon):
    r = anon.post('/api/login', json={'username': 'root', 'password': ''})
    body = r.json()
    assert r.status_code == 200 and body['username'] == 'root' and body['session_id']
    assert anon.post('/api/whoami').json()['id'] == body['user_id']  #cookie, empty body
    bearer = TestClient(app)
    r = bearer.post('/api/whoami', headers={'Authorization': 'Bearer ' + body['session_id']})
    assert r.status_code == 200 and r.json()['id'] == body['user_id']


def test_unauthenticated_and_bad_session(anon):
    assert anon.post('/api/get_projects').status_code == 401
    r = anon.post('/api/get_projects', headers={'Authorization': 'Bearer nope'})
    assert r.status_code == 401 and set(r.json()) == {'faultcode', 'faultstring'}


def test_bad_login_is_401(anon):
    assert anon.post('/api/login', json={'username': 'root', 'password': 'wrong'}).status_code == 401


def test_round_trip_and_bare_json_result(root):
    r = root.post('/api/add_project', json={'project': {'name': 'api route project'}})
    assert r.status_code == 200, r.text
    pid = r.json()['id']
    r = root.post('/api/get_project', json={'project_id': pid})
    assert r.status_code == 200 and r.json()['name'] == 'api route project'


def test_unknown_and_missing_arguments_are_rejected(root):
    r = root.post('/api/get_project', json={'project_id': 1, 'bogus': 1})
    assert r.status_code == 400 and 'bogus' in r.json()['faultstring']
    assert root.post('/api/get_project', json={}).status_code == 400
    assert root.post('/api/get_project', json=[1]).status_code == 400
    assert root.post('/api/get_project', content=b'{nope').status_code == 400


def test_old_parameter_names_still_work(root):
    #existing-client argument names ('username' -> 'uname') are accepted as well as the real ones
    for args in ({'username': 'root'}, {'uname': 'root'}):
        r = root.post('/api/get_user_by_name', json=args)
        assert r.status_code == 200 and r.json()['username'] == 'root'


def test_caller_cannot_choose_who_it_is(root):
    r = root.post('/api/whoami', json={'user_id': 999})
    assert r.status_code == 200 and r.json()['id'] == 1


def test_unknown_function_is_404(root):
    assert root.post('/api/not_a_function').status_code == 404
    assert root.get('/api/get_projects').status_code == 405


def test_logout_revokes_the_session(app):
    c = TestClient(app)
    sid = c.post('/api/login', json={'username': 'root', 'password': ''}).json()['session_id']
    h = {'Authorization': 'Bearer ' + sid}
    assert TestClient(app).post('/api/whoami', headers=h).status_code == 200
    assert TestClient(app).post('/api/logout', headers=h).status_code == 200
    assert TestClient(app).post('/api/whoami', headers=h).status_code == 401


def test_openapi_is_generated_from_the_registry(app, anon):
    doc = anon.get('/api/openapi.json').json()
    op = doc['paths']['/api/get_project']['post']
    schema = op['requestBody']['content']['application/json']['schema']
    assert schema['required'] == ['project_id'] and schema['additionalProperties'] is False
    assert schema['properties']['include_deleted_networks']['default'] is False
    assert len(doc['paths']) == len(app.state.registry)
    assert 'user_id' not in schema['properties']


def test_prefix_is_configurable_and_may_be_empty():
    def paths(**kw):
        app = create_app(Settings(db_url='sqlite://', **kw), connect=False)
        return {r.path for r in app.routes}
    assert '/api/get_project' in paths() and '/get_project' not in paths()
    assert '/v1/get_project' in paths(api_prefix='v1')
    assert '/get_project' in paths(api_prefix='')


def test_name_clashes_are_refused_at_startup(monkeypatch):
    from hydra_base.api import load_api
    from hydra_base.server import routes
    registry = load_api()
    monkeypatch.setattr(registry, 'names', lambda: ['health', 'get_project'])
    with pytest.raises(RuntimeError, match='health'):
        routes.check_names(registry, Settings(api_prefix=''))
    routes.check_names(registry, Settings(api_prefix='api'))  #'health' is fine under a prefix
    with pytest.raises(RuntimeError, match='differ'):
        routes.check_names(registry, Settings(api_prefix='json'))


def test_every_function_name_is_free_of_server_paths():
    from hydra_base.api import load_api
    from hydra_base.server import routes
    routes.check_names(load_api(), Settings(api_prefix=''))
