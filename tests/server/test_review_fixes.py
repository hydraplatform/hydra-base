"""Findings from the review of the server PR: /rpc, the password hash on /api, password_login_disabled,
the per-thread audit user, the manifest and permissions-report checks."""
import tempfile
import threading
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import db
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from hydra_base.server.transaction import request_transaction


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/review_fixes_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url, login_max_failures=1000))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    yield app
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


def login(app, prefix='api', username='root', password=''):
    c = TestClient(app)
    r = c.post('/%s/login' % prefix, json={'username': username, 'password': password})
    return c, r


def test_rpc_serves_the_same_routes_as_api(app):
    c, r = login(app, 'rpc')
    assert r.status_code == 200 and r.json()['username'] == 'root'
    assert c.post('/rpc/whoami').json()['id'] == r.json()['user_id']
    schema = c.get('/rpc/openapi.json').json()
    assert '/rpc/whoami' in schema['paths'] and '/api/whoami' not in schema['paths']
    assert TestClient(app).post('/rpc/get_projects').status_code == 401


def test_rpc_is_strict_about_arguments(app):
    c, _ = login(app, 'rpc')
    r = c.post('/rpc/whoami', json={'no_such_argument': 1})
    assert r.status_code == 400


def test_rpc_can_be_turned_off_and_must_not_clash():
    from hydra_base.api import load_api
    from hydra_base.server import routes, rpc
    registry = load_api()
    assert rpc.build_routes(registry, Settings(rpc_prefix='')) == []
    with pytest.raises(RuntimeError):
        routes.check_names(registry, Settings(api_prefix='api', rpc_prefix='api'))


def test_api_route_never_returns_a_password_hash(app):
    c, _ = login(app, 'api')
    user = c.post('/api/get_user_by_name', json={'username': 'root'}).json()
    assert user['username'] == 'root'
    assert 'password' not in user
    c.post('/api/add_user', json={'user': {'username': 'hashcheck', 'password': 'pw', 'display_name': 'h'}})
    again = c.post('/api/get_user_by_name', json={'username': 'hashcheck'}).json()
    assert 'password' not in again and '$2' not in str(again)


@pytest.mark.parametrize('route', ['/api/login', '/rpc/login'])
def test_password_login_disabled_blocks_every_password_login(app, route):
    from hydra_base.lib import users
    c, _ = login(app)
    c.post('/api/add_user', json={'user': {'username': 'second_factor_only', 'password': 'pw', 'display_name': 's'}})
    ok = TestClient(app).post(route, json={'username': 'second_factor_only', 'password': 'pw'})
    assert ok.status_code == 200
    with request_transaction():
        users.set_password_login_disabled(['second_factor_only'], True, user_id=1)
    refused = TestClient(app).post(route, json={'username': 'second_factor_only', 'password': 'pw'})
    wrong = TestClient(app).post(route, json={'username': 'root', 'password': 'wrong'})
    assert refused.status_code == 401
    assert refused.json() == wrong.json()  #nothing tells the two apart
    legacy = TestClient(app).post('/json', json={'login': {'username': 'second_factor_only', 'password': 'pw'}})
    assert legacy.status_code == 401
    with request_transaction():
        users.set_password_login_disabled(['second_factor_only'], False, user_id=1)
    assert TestClient(app).post(route, json={'username': 'second_factor_only', 'password': 'pw'}).status_code == 200


def test_the_audit_user_is_per_thread():
    seen = {}
    barrier = threading.Barrier(2)

    def work(name, user_id):
        db.set_audit_user(user_id)
        barrier.wait()  #both threads have set theirs before either reads
        time.sleep(0.05)
        seen[name] = db.get_audit_user()

    threads = [threading.Thread(target=work, args=('a', 11)), threading.Thread(target=work, args=('b', 22))]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert seen == {'a': 11, 'b': 22}


def test_request_transaction_clears_the_audit_user(app):
    with request_transaction():
        db.set_audit_user(5)
    assert db.get_audit_user() is None


def test_manifest_flags_an_optional_parameter_becoming_required():
    from hydra_base.api.manifest import breaking_changes

    def manifest(required):
        return {'functions': {'f': {'aliases': [], 'legacy_params': {},
                                    'params': [{'name': 'a', 'default': None, 'required': required}]}}}
    problems = breaking_changes(manifest(False), manifest(True))
    assert problems == ['f: optional parameter a became required']
    assert breaking_changes(manifest(True), manifest(False)) == []
    assert breaking_changes(manifest(False), manifest(False)) == []


def test_permissions_report_counts_required_role_functions(app):
    from hydra_base.api import load_api
    from hydra_base.server.permissions_report import report, required_by_function, required_roles_by_function
    registry = load_api()
    roles = required_roles_by_function(registry)
    assert roles.get('bulk_set_network_owners') == ('admin',)
    needs, unchecked = required_by_function(registry)
    assert 'bulk_set_network_owners' not in unchecked
    text = report(db.DBSession, registry)
    developer = text.split("Role 'developer'")[1].split('\nRole ')[0]
    assert 'bulk_set_network_owners' in developer and 'role admin' in developer
    admin = text.split("Role 'admin'")[1].split('\nRole ')[0]
    assert 'role admin' not in admin
    hb.db.close_session()
