import pytest

from hydra_base.api.adapter import bind_arguments, prepare_result
from hydra_base.api.errors import AuthenticationFailed, BadRequest
from hydra_base.api.registry import describe


def get_thing(thing_id, include_x=False, label='N', **kwargs):
    return kwargs


def renamed(new_name, purge='N', **kwargs):
    pass


def noauth(a):
    pass


GET = describe(get_thing)
REN = describe(renamed, legacy_params={'old_name': 'new_name'}, legacy_defaults={'purge': 'Y'})
OPEN = describe(noauth, auth=False)


def test_named_arguments():
    args, kw = bind_arguments(GET, {'thing_id': 3}, user_id=7)
    assert args == () and kw == {'thing_id': 3, 'user_id': 7}


def test_positional_list():
    _, kw = bind_arguments(GET, [3, 'Y'], user_id=7)
    assert kw['thing_id'] == 3 and kw['include_x'] is True


def test_bool_default_params_accept_flags():
    for sent, expected in (('Y', True), ('N', False), (True, True), (False, False), ('true', True)):
        _, kw = bind_arguments(GET, {'thing_id': 1, 'include_x': sent}, user_id=1)
        assert kw['include_x'] is expected
    with pytest.raises(BadRequest):
        bind_arguments(GET, {'thing_id': 1, 'include_x': 'maybe'}, user_id=1)


def test_string_flag_defaults_are_passed_through():
    _, kw = bind_arguments(GET, {'thing_id': 1, 'label': 'Y'}, user_id=1)
    assert kw['label'] == 'Y'


def test_client_cannot_choose_user_id():
    _, kw = bind_arguments(GET, {'thing_id': 1, 'user_id': 999}, user_id=7)
    assert kw['user_id'] == 7


def test_unauthenticated_call_rejected():
    with pytest.raises(AuthenticationFailed):
        bind_arguments(GET, {'thing_id': 1}, user_id=None)
    assert bind_arguments(OPEN, {'a': 1})[1] == {'a': 1}


def test_unknown_and_missing_parameters():
    with pytest.raises(BadRequest, match='unknown parameter'):
        bind_arguments(GET, {'thing_id': 1, 'bogus': 1}, user_id=1)
    with pytest.raises(BadRequest, match='missing required'):
        bind_arguments(GET, {}, user_id=1)
    with pytest.raises(BadRequest):
        bind_arguments(GET, [1, 2, 3, 4], user_id=1)
    with pytest.raises(BadRequest):
        bind_arguments(GET, 'x', user_id=1)


def test_legacy_rename_and_defaults():
    _, kw = bind_arguments(REN, {'old_name': 'a'}, user_id=1)
    assert kw['new_name'] == 'a' and kw['purge'] == 'Y'
    _, kw = bind_arguments(REN, {'new_name': 'a'}, user_id=1, legacy=False)
    assert 'purge' not in kw
    _, kw = bind_arguments(REN, {'new_name': 'a', 'purge': 'N'}, user_id=1)
    assert kw['purge'] == 'N'
    with pytest.raises(BadRequest, match='twice'):
        bind_arguments(REN, {'old_name': 'a', 'new_name': 'b'}, user_id=1)


def test_dicts_become_jsonobjects():
    from hydra_base.lib.objects import JSONObject
    def f(project, items=None, **kw): pass
    _, kw = bind_arguments(describe(f), {'project': {'name': 'p'}, 'items': [{'a': 1}, {'a': 2}]}, user_id=1)
    assert isinstance(kw['project'], JSONObject) and kw['project'].name == 'p'
    assert all(isinstance(i, JSONObject) for i in kw['items'])


def test_prepare_result():
    import datetime, decimal, enum
    class E(enum.Enum):
        A = 'a'
    out = prepare_result({'d': decimal.Decimal('1.5'), 't': datetime.datetime(2020, 1, 2),
                          'l': (1, 2), 'e': E.A, 1: None})
    assert out == {'d': '1.5', 't': '2020-01-02T00:00:00', 'l': [1, 2], 'e': 'a', '1': None}
