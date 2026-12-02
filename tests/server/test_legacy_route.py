"""
The legacy POST /json route, exercised in-process against a throwaway sqlite
database (never the configured database: the URL is passed explicitly).
"""
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/server_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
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
    r = c.post('/json', json={'login': {'username': 'root', 'password': ''}})
    assert r.status_code == 200, r.text
    return c


def call(client, name, args=None):
    return client.post('/json', json={name: args if args is not None else {}})


def test_health(anon):
    r = anon.get('/health')
    assert r.status_code == 200 and r.json()['functions'] > 300


def test_unauthenticated_call_is_rejected_with_a_fault(anon):
    r = call(anon, 'get_projects')
    assert r.status_code == 401
    assert set(r.json()) == {'faultcode', 'faultstring'}
    assert r.json()['faultcode'] == 'Client.AuthenticationError'


def test_login_sets_the_legacy_session_cookie(anon):
    r = call(anon, 'login', {'username': 'root', 'password': ''})
    assert r.status_code == 200
    assert r.json() == {'user_id': 1}  #exactly the original LoginResponse
    cookie = r.headers['set-cookie']
    assert cookie.startswith('beaker.session.id=') and 'HttpOnly' in cookie
    assert call(anon, 'get_projects').status_code == 200


@pytest.mark.parametrize('args', [{'username': 'root', 'password': 'wrong'},
                                  {'username': 'nobody', 'password': 'x'},
                                  {'username': 'root'},
                                  {}])
def test_bad_logins_are_401_and_reveal_nothing(anon, args):
    r = call(anon, 'login', args)
    assert r.status_code == 401
    assert 'nobody' not in r.text and 'wrong' not in r.text


def test_failed_logins_are_counted(anon):
    from hydra_base.db.model import User
    call(anon, 'login', {'username': 'root', 'password': 'wrong'})
    user = hb.db.DBSession.query(User).filter(User.username == 'root').one()
    assert user.failed_logins >= 1
    hb.db.close_session()
    #a correct login resets the count
    call(anon, 'login', {'username': 'root', 'password': ''})
    user = hb.db.DBSession.query(User).filter(User.username == 'root').one()
    assert user.failed_logins == 0
    hb.db.close_session()


def test_api_call_round_trip(root):
    r = call(root, 'add_project', {'project': {'name': 'route test project'}})
    assert r.status_code == 200, r.text
    project = r.json()
    assert project['id'] and project['name'] == 'route test project'

    r = call(root, 'get_project', {'project_id': project['id']})
    assert r.status_code == 200 and r.json()['name'] == 'route test project'

    r = call(root, 'get_projects')  #the user defaults to the caller
    assert r.status_code == 200
    assert project['id'] in [p['id'] for p in r.json()]


def test_changes_are_committed(app, root):
    r = call(root, 'add_project', {'project': {'name': 'committed project'}})
    pid = r.json()['id']
    other = TestClient(app)
    other.post('/json', json={'login': {'username': 'root', 'password': ''}})
    assert call(other, 'get_project', {'project_id': pid}).status_code == 200


def test_client_cannot_choose_who_it_is(root):
    r = call(root, 'whoami', {'user_id': 999})
    assert r.status_code == 200 and r.json()['id'] == 1
    r = root.post('/json', json={'whoami': {}}, cookies={'user_id': '999'})
    assert r.json()['id'] == 1


def test_not_found_maps_to_404_with_the_old_fault_code(root):
    r = call(root, 'get_project', {'project_id': 987654})
    assert r.status_code == 404
    assert r.json()['faultcode'] == 'HydraError 300'  #the original wire code


def test_unknown_function_and_bad_requests(root):
    assert call(root, 'no_such_function').status_code == 404
    assert call(root, 'get_project', {}).status_code == 400  #required argument missing
    assert root.post('/json', content=b'not json').status_code == 400
    assert root.post('/json', json={'a': {}, 'b': {}}).status_code == 400
    assert root.post('/json', json=['x']).status_code == 400
    r = call(root, 'search_datasets', {'dimension': 'x'})
    assert r.status_code == 400 and set(r.json()) == {'faultcode', 'faultstring'}


def test_unknown_arguments_are_ignored_like_the_old_server_unless_strict(app, root):
    pid = call(root, 'add_project', {'project': {'name': 'extras'}}).json()['id']
    assert call(root, 'get_project', {'project_id': pid, 'appname': 'x', 'bogus': 1}).status_code == 200
    strict = create_app(Settings(strict_arguments=True), connect=False)
    c = TestClient(strict)
    c.cookies.set('beaker.session.id', root.cookies.get('beaker.session.id'))
    r = call(c, 'get_project', {'project_id': pid, 'bogus': 1})
    assert r.status_code == 400 and 'bogus' in r.json()['faultstring']


def test_unexpected_errors_do_not_leak_details(app, root, monkeypatch):
    from hydra_base.server import legacy
    def boom(*a, **kw):
        raise RuntimeError('secret internal detail')
    monkeypatch.setattr(legacy.adapter, 'call', boom)
    r = call(root, 'whoami')
    assert r.status_code == 500 and 'secret' not in r.text


def test_body_size_limit(app):
    small = create_app(Settings(max_body_bytes=100), connect=False)
    r = TestClient(small).post('/json', content=b'{"login": {"username": "%s"}}' % (b'x' * 500))
    assert r.status_code == 400 and 'too large' in r.json()['faultstring']


def test_logout_ends_the_session(app, root):
    assert call(root, 'get_projects').status_code == 200
    assert call(root, 'logout', {'session_id': None}).json() == 'OK'
    assert call(root, 'get_projects').status_code == 401


def test_get_remote_session_adopts_a_session_from_elsewhere(app, root):
    session_id = root.cookies.get('beaker.session.id')
    assert session_id
    newcomer = TestClient(app)
    assert call(newcomer, 'get_projects').status_code == 401
    r = call(newcomer, 'get_remote_session', {'session_id': session_id})
    assert r.status_code == 200 and r.json()['user_id'] == 1
    assert call(newcomer, 'get_projects').status_code == 200
    assert call(TestClient(app), 'get_remote_session', {'session_id': 'bogus'}).json() is None


def test_boolean_flags_are_accepted_as_y_n(root):
    pid = call(root, 'add_project', {'project': {'name': 'flags'}}).json()['id']
    for flag in ('Y', 'N', True, False):
        r = call(root, 'get_project', {'project_id': pid, 'include_deleted_networks': flag})
        assert r.status_code == 200, (flag, r.text)
    assert call(root, 'get_project', {'project_id': pid, 'include_deleted_networks': 'maybe'}).status_code == 400


def test_legacy_route_is_optional_and_its_path_configurable():
    """No DB needed: routes are built without connecting."""
    from hydra_base.server.app import create_app
    def paths(**kw):
        app = create_app(Settings(db_url='sqlite://', **kw), connect=False)
        return {r.path for r in app.routes}
    assert '/json' in paths()
    assert '/rpc-legacy' in paths(json_path='rpc-legacy')
    off = paths(legacy_route=False)
    assert '/json' not in off and '/health' in off


def test_get_dataset_keeps_the_stored_text_of_a_value(root):
    """JSONObject turns digit-only strings into numbers; a dataset value must stay as stored."""
    for kind, text in (('descriptor', '007'), ('scalar', '1.50')):
        r = call(root, 'add_dataset', {'data_type': kind, 'val': text, 'name': 'typed %s' % kind, 'flush': True})
        assert r.status_code == 200, r.text
        assert r.json()['value'] == text
        got = call(root, 'get_dataset', {'dataset_id': r.json()['id']}).json()
        assert got['value'] == text and isinstance(got['value'], str)


def test_update_rule_keeps_project_rules_on_the_project_and_defaults_what_is_left_out(root):
    pid = call(root, 'add_project', {'project': {'name': 'rule project'}}).json()['id']
    rule = call(root, 'add_rule', {'rule': {'name': 'rr', 'value': 'x = 1', 'ref_key': 'PROJECT', 'ref_id': pid}})
    assert rule.status_code == 200, rule.text
    updated = call(root, 'update_rule', {'rule': {'id': rule.json()['id'], 'name': 'rr', 'value': 'x = 2',
                                                  'ref_key': 'PROJECT', 'ref_id': pid}})
    assert updated.status_code == 200, updated.text  #no format or status given: must not be a NOT NULL failure
    body = updated.json()
    assert body['project_id'] == pid and body.get('network_id') is None
    assert body['format'] and body['status'] == 'A'


def test_endpoints_that_answered_OK_still_do(root):
    pid = call(root, 'add_project', {'project': {'name': 'ok project'}}).json()['id']
    assert call(root, 'set_project_status', {'project_id': pid, 'status': 'X'}).json() == 'OK'
    assert call(root, 'delete_project', {'project_id': pid}).json() == 'OK'


def test_a_user_who_has_a_role_can_be_deleted(root):
    created = call(root, 'add_user', {'user': {'username': 'role holder', 'password': 'pw'}})
    assert created.status_code == 200, created.text
    uid = created.json()['id']
    role = call(root, 'get_role_by_code', {'role_code': 'developer'}).json()
    assert call(root, 'set_user_role', {'new_user_id': uid, 'role_id': role['id']}).status_code == 200
    assert call(root, 'delete_user', {'user_id': uid}).json() == 'OK'
