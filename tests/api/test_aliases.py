import pytest

from hydra_base.api import registry as reg
from hydra_base.api.adapter import bind_arguments
from hydra_base.api.aliases import expose_alias
from hydra_base.api.registry import Registry, RegistryError, load_api


@pytest.fixture()
def fresh(monkeypatch):
    r = Registry()
    monkeypatch.setattr(reg, 'registry', r)
    import hydra_base.api.aliases as aliases
    monkeypatch.setattr(aliases, 'registry', r)
    return r


def get_resource_attributes(ref_key, ref_id, type_id=None, **kwargs):
    return ('attrs', ref_key, ref_id, type_id, kwargs.get('user_id'))


def test_alias_takes_signature_from_target(fresh):
    expose_alias('get_node_attributes', get_resource_attributes,
                 fixed={'ref_key': 'NODE'}, rename={'node_id': 'ref_id'})
    e = fresh.get('get_node_attributes')
    assert e.param_names == ('node_id', 'type_id')
    assert e.params[0].required and not e.params[1].required

    _, kw = bind_arguments(e, {'node_id': 4}, user_id=9)
    assert e.func(**kw) == ('attrs', 'NODE', 4, None, 9)


def test_alias_post_and_unknown_param(fresh):
    expose_alias('x', get_resource_attributes, fixed={'ref_key': 'A'},
                 post=lambda r: {'ref_id': r[2]})
    e = fresh.get('x')
    assert e.func(ref_id=7, user_id=1) == {'ref_id': 7}
    with pytest.raises(RegistryError):
        expose_alias('y', get_resource_attributes, fixed={'nope': 1})


def test_real_aliases_registered():
    r = load_api()
    expected = ['get_node_attributes', 'add_link_attribute', 'get_all_group_attributes',
                'add_network_attrs_from_type', 'get_project_notes', 'add_node_note',
                'activate_network', 'delete_scenario', 'purge_group', 'get_link_data',
                'get_resourcegroup_data', 'convert_unit', 'whoami', 'delete_resourceattr']
    for name in expected:
        assert name in r, name


def test_real_alias_binding():
    r = load_api()
    _, kw = bind_arguments(r.get('delete_scenario'), {'scenario_id': 3}, user_id=1)
    assert 'status' not in kw
    _, kw = bind_arguments(r.get('purge_link'), {'link_id': 3}, user_id=1)
    assert kw['purge_data'] is True              #old server default 'Y'
    _, kw = bind_arguments(r.get('purge_link'), {'link_id': 3, 'purge_data': 'N'}, user_id=1)
    assert kw['purge_data'] is False
    _, kw = bind_arguments(r.get('get_resourcegroup_data'),
                           {'resourcegroup_id': 5, 'scenario_id': 2, 'get_parent_data': 'Y'}, user_id=1)
    assert kw['resourcegroup_id'] == 5 and kw['get_parent_data'] is True


def test_dropped_broken_endpoints_stay_dropped():
    r = load_api()
    for name in ('add_attribute_no_checks', 'check_json', 'get_network_scenarios',
                 'get_scenario_rules', 'get_network_as_json'):
        assert name not in r
