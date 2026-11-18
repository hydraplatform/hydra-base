"""
The unmodified hydra-client-python talking to the new server over real HTTP.
Uses a throwaway sqlite database (the URL is passed explicitly).
"""
import socket
import tempfile
import threading
import time

import pytest

uvicorn = pytest.importorskip('uvicorn')
hydra_client = pytest.importorskip('hydra_client')

import hydra_base as hb
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings


@pytest.fixture(scope='module')
def server_url():
    url = 'sqlite:///%s/client_compat_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    app = create_app(Settings(db_url=url))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()

    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    port = sock.getsockname()[1]
    sock.close()
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=port, log_level='warning'))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.1)
    assert server.started
    yield 'http://127.0.0.1:%d' % port
    server.should_exit = True
    thread.join(10)
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


@pytest.fixture()
def client(server_url):
    c = hydra_client.RemoteJSONConnection(url=server_url, app_name='compat test')
    c.login('root', '')
    return c


#The remote client sends keyword arguments as the argument object. (It sends only
#its first positional argument, and the old Spyne server matched a dict by name
#and a list by position, so positional calls never worked remotely.)


def test_login_gives_a_session(client):
    assert client.user_id == 1
    assert client.session_id


def test_project_round_trip_through_the_client(client):
    project = client.add_project(project={'name': 'client compat'})
    assert project.id and project.name == 'client compat'
    assert client.get_project(project_id=project.id).name == 'client compat'
    assert project.id in [p.id for p in client.get_projects()]
    #the client turns True/False into 'Y'/'N'
    assert client.get_project(project_id=project.id, include_deleted_networks=True).id == project.id


def test_errors_reach_the_client_as_request_errors(client):
    with pytest.raises(hydra_client.exception.RequestError) as exc:
        client.get_project(project_id=987654)
    assert 'NoObjectFoundError' in str(exc.value)


def test_wrong_password_is_rejected(server_url):
    c = hydra_client.RemoteJSONConnection(url=server_url, app_name='compat test')
    with pytest.raises(hydra_client.exception.RequestError):
        c.login('root', 'wrong')


def test_logout(client):
    client.logout()
    with pytest.raises(hydra_client.exception.RequestError):
        client.get_projects()
