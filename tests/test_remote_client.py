"""
The unchanged hydra_client.RemoteJSONConnection against hydra_base.server over HTTP.

Only keyword arguments are used: the client sends just its first positional argument, so
positional calls cannot carry several arguments to any server.
"""
import pytest

from hydra_client.connection import RemoteJSONConnection
from hydra_client.exception import RequestError


@pytest.fixture()
def remote(http_server):
    c = RemoteJSONConnection(url='http://127.0.0.1:%d' % http_server.port, app_name='Remote client test')
    c.login('root', '')
    return c


def test_login_sets_user_and_session(remote):
    assert remote.user_id == 1
    assert remote.session_id


def test_calls_with_keyword_arguments_and_nested_objects(remote):
    user = remote.get_user_by_name(uname='root')
    assert user.username == 'root'
    assert 'password' not in user
    p = remote.add_project(project={'name': 'remote client project'})
    assert remote.get_project(project_id=p.id).name == 'remote client project'
    assert remote.get_project(project_id=p.id).name == p['name']


def test_booleans_go_as_Y_and_N_and_OK_is_a_status(remote):
    p = remote.add_project(project={'name': 'to delete'})
    assert remote.delete_project(project_id=p.id) == {'status': 'OK'}


def test_faults_become_request_errors(remote):
    with pytest.raises(RequestError) as e:
        remote.get_project(project_id=987654)
    assert 'HydraError' in str(e.value)


def test_a_wrong_password_is_refused(http_server):
    c = RemoteJSONConnection(url='http://127.0.0.1:%d' % http_server.port)
    with pytest.raises(RequestError):
        c.login('root', 'wrong')
