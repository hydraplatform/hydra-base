"""Image and file uploads: names cannot escape the storage directory, access follows ownership."""
import base64
import os
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base import config
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings


def b64(data):
    return base64.b64encode(data).decode()


@pytest.fixture(scope='module')
def app():
    url = 'sqlite:///%s/static_test_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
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


@pytest.fixture(scope='module')
def store(tmp_path_factory):
    base = tmp_path_factory.mktemp('store')
    if config.CONFIG is None:
        config.load_config()
    saved = {o: config.get('filesys', o) for o in ('img_src', 'file_src')}
    config.CONFIG.set('filesys', 'img_src', str(base / 'images'))
    config.CONFIG.set('filesys', 'file_src', str(base / 'files'))
    yield base
    for o, v in saved.items():
        config.CONFIG.set('filesys', o, v)


def login(app, username, password):
    c = TestClient(app)
    r = c.post('/json', json={'login': {'username': username, 'password': password}})
    assert r.status_code == 200, r.text
    return c


def call(c, name, args):
    return c.post('/json', json={name: args})


@pytest.fixture(scope='module')
def root(app, store):
    return login(app, 'root', '')


@pytest.fixture(scope='module')
def other(app, root):
    r = call(root, 'add_user', {'user': {'username': 'uploader', 'password': 'pw'}})
    assert r.status_code == 200, r.text
    return login(app, 'uploader', 'pw')


@pytest.fixture(scope='module')
def project_id(root):
    r = call(root, 'add_project', {'project': {'name': 'files project'}})
    assert r.status_code == 200, r.text
    return r.json()['id']


def test_a_file_round_trips_as_base64_and_binary_survives(root, project_id):
    data = bytes(range(256))
    r = call(root, 'add_file', {'resource_type': 'project', 'resource_id': project_id, 'name': 'a.bin', 'file': b64(data)})
    assert r.status_code == 200 and r.json() == 'OK'
    r = call(root, 'get_file', {'resource_type': 'project', 'resource_id': project_id, 'name': 'a.bin'})
    assert base64.b64decode(r.json()) == data
    r = call(root, 'remove_file', {'resource_type': 'project', 'resource_id': project_id, 'name': 'a.bin'})
    assert r.status_code == 200
    r = call(root, 'get_file', {'resource_type': 'project', 'resource_id': project_id, 'name': 'a.bin'})
    assert r.status_code == 404


@pytest.mark.parametrize('name', ['../x', '..', '/etc/passwd', 'a/b', '.hidden', 'x\x00y', 'a\\b', '', 'dot.', 'a' * 101])
def test_names_that_are_paths_are_refused(root, project_id, store, name):
    r = call(root, 'add_file', {'resource_type': 'project', 'resource_id': project_id, 'name': name, 'file': b64(b'x')})
    assert r.status_code == 400, (name, r.text)
    assert not any(n == 'x' for _, _, fs in os.walk(str(store)) for n in fs)


def test_resource_type_cannot_be_a_path(root, project_id, store):
    for rt in ('../../etc', 'network/../..', '/tmp'):
        r = call(root, 'add_file', {'resource_type': rt, 'resource_id': project_id, 'name': 'x', 'file': b64(b'x')})
        assert r.status_code == 400, rt


def test_a_file_is_never_overwritten(root, project_id):
    args = {'resource_type': 'project', 'resource_id': project_id, 'name': 'once.txt', 'file': b64(b'one')}
    assert call(root, 'add_file', args).status_code == 200
    args['file'] = b64(b'two')
    assert call(root, 'add_file', args).status_code == 500  #HydraError: already exists
    r = call(root, 'get_file', {k: args[k] for k in ('resource_type', 'resource_id', 'name')})
    assert base64.b64decode(r.json()) == b'one'


def test_other_users_cannot_touch_a_project_they_do_not_own(root, other, project_id):
    args = {'resource_type': 'project', 'resource_id': project_id, 'name': 'secret.txt'}
    assert call(root, 'add_file', dict(args, file=b64(b'private'))).status_code == 200
    for fn in ('get_file', 'remove_file'):
        assert call(other, fn, args).status_code == 403, fn
    assert call(other, 'add_file', dict(args, name='mine.txt', file=b64(b'x'))).status_code == 403


def test_a_missing_resource_is_a_404(root):
    r = call(root, 'get_file', {'resource_type': 'project', 'resource_id': 99999, 'name': 'x'})
    assert r.status_code == 404


def test_bad_base64_and_oversize_are_refused(root, project_id):
    args = {'resource_type': 'project', 'resource_id': project_id, 'name': 'bad.txt'}
    assert call(root, 'add_file', dict(args, file='not base64!!')).status_code == 400
    config.CONFIG.set('filesys', 'max_bytes', '10')
    try:
        assert call(root, 'add_file', dict(args, file=b64(b'x' * 11))).status_code == 400
        assert call(root, 'add_file', dict(args, name='ok.txt', file=b64(b'x' * 10))).status_code == 200
    finally:
        config.CONFIG.remove_option('filesys', 'max_bytes')


def test_images_are_admin_only_to_change_and_limited_to_image_types(root, other):
    png = b'\x89PNG\r\n\x1a\n' + bytes(range(100))
    assert call(other, 'add_image', {'name': 'bg.png', 'file': b64(png)}).status_code == 403
    assert call(root, 'add_image', {'name': 'bg.png', 'file': b64(png)}).status_code == 200
    assert call(root, 'add_image', {'name': 'run.html', 'file': b64(b'<script>')}).status_code == 400
    assert call(root, 'add_image', {'name': '../bg.png', 'file': b64(png)}).status_code == 400
    r = call(other, 'get_image', {'name': 'bg.png'})
    assert base64.b64decode(r.json()) == png
    assert call(other, 'remove_image', {'name': 'bg.png'}).status_code == 403
    assert call(root, 'remove_image', {'name': 'bg.png'}).status_code == 200
    assert call(root, 'get_image', {'name': 'bg.png'}).status_code == 404


def test_a_symlink_cannot_lead_out_of_the_store(root, project_id, store, tmp_path):
    outside = tmp_path / 'outside'
    outside.mkdir()
    d = store / 'files' / 'project' / str(project_id)
    d.mkdir(parents=True, exist_ok=True)
    (d / 'link.txt').symlink_to(outside / 'target.txt')
    r = call(root, 'add_file', {'resource_type': 'project', 'resource_id': project_id, 'name': 'link.txt', 'file': b64(b'x')})
    assert r.status_code == 400
    assert not (outside / 'target.txt').exists()
