"""
Checks, against the real registry, that the legacy wire contract of the old
hydra-server (Spyne) endpoints is reproduced by the adapter.
"""
import pytest

from hydra_base.api.adapter import bind_arguments
from hydra_base.api.errors import AuthenticationFailed, BadRequest
from hydra_base.api.registry import load_api

REG = load_api()


def kw(name, payload, user_id=7):
    return bind_arguments(REG.get(name), payload, user_id=user_id)[1]


def test_target_user_is_distinct_from_caller():
    k = kw('delete_user', {'user_id': 5}, user_id=7)
    assert k['deleted_user_id'] == 5 and k['user_id'] == 7
    k = kw('update_user_password', {'user_id': 5, 'new_password': 'x'}, user_id=7)
    assert k['new_pwd_user_id'] == 5 and k['user_id'] == 7
    for fn in ('get_user_roles', 'get_user_permissions'):
        k = kw(fn, {'user_id': 5}, user_id=7)
        assert k['uid'] == 5 and k['user_id'] == 7


def test_get_projects_defaults_to_the_caller():
    assert kw('get_projects', {}, user_id=7)['uid'] == 7
    assert kw('get_projects', {'user_id': 5}, user_id=7)['uid'] == 5
    with pytest.raises(AuthenticationFailed):
        kw('get_projects', {}, user_id=None)


def test_caller_identity_cannot_be_overridden_elsewhere():
    k = kw('get_project', {'project_id': 3, 'user_id': 999}, user_id=7)
    assert k['user_id'] == 7


def test_old_defaults_are_applied_on_the_legacy_route_only():
    k = kw('get_network', {'network_id': 1})
    assert k['include_attributes'] is False
    assert k['include_data'] is True
    assert k['include_results'] is False
    _, k = bind_arguments(REG.get('get_network'), {'network_id': 1}, user_id=7, legacy=False)
    assert 'include_data' not in k


def test_flags_sent_as_y_n():
    k = kw('get_network', {'network_id': 1, 'include_data': 'N', 'include_results': 'Y'})
    assert k['include_data'] is False and k['include_results'] is True


def test_renamed_parameters():
    assert kw('add_dataset', {'datatype': 'scalar', 'value': '1'})['data_type'] == 'scalar'
    assert 'network' in kw('add_network', {'net': {'name': 'n'}})
    assert kw('set_link_status', {'link_id': 1, 'status_code': 'X'})['status'] == 'X'


def test_ignored_parameters_are_accepted_and_dropped():
    k = kw('add_rule', {'rule': {'name': 'r'}, 'include_network_users': 'Y'})
    assert 'include_network_users' not in k
    with pytest.raises(BadRequest):
        bind_arguments(REG.get('add_rule'), {'rule': {'name': 'r'}, 'bogus': 1}, user_id=7)
    #...but the legacy route ignores unknown arguments, as the old server did
    _, k = bind_arguments(REG.get('add_rule'), {'rule': {'name': 'r'}, 'bogus': 1},
                          user_id=7, strict=False)
    assert 'bogus' not in k


def test_search_datasets_accepts_the_old_parameter_names():
    k = kw('search_datasets', {'name': 'flow', 'metadata_name': 'source', 'inc_metadata': 'Y'})
    assert k['dataset_name'] == 'flow' and k['metadata_key'] == 'source'
    assert k['inc_metadata'] == 'Y'  #hydra_base compares this flag as a string
    #the old 'dimension' and 'unit' filters never worked and do not exist: always rejected
    for old in ('dimension', 'unit'):
        for strict in (True, False):
            with pytest.raises(BadRequest, match='not supported'):
                bind_arguments(REG.get('search_datasets'), {old: 'x'}, user_id=7, strict=strict)


def test_delete_duplicate_resourceattributes_can_be_scoped_to_a_network():
    assert 'network_id' not in kw('delete_duplicate_resourceattributes', {})  #function default (None) applies
    assert kw('delete_duplicate_resourceattributes', {'network_id': 4})['network_id'] == 4


def test_every_authenticated_function_takes_user_id():
    for e in REG.entries():
        assert e.accepts_user_id or not e.auth, e.name
