"""
The call sequence the golden corpus records and replays. Wire format of the
ORIGINAL hydra-server: ``{function: {named arguments}}``, booleans as 'Y'/'N'.

Run on a fresh database that has the default users, permissions and units, with
``root`` (empty password) as the only user. Later steps refer to earlier replies
with ``Ref(step_label, 'path.to.value')``.

Each step is (label, function, arguments). Steps that are expected to fail
(unknown names, missing arguments, no session...) are there on purpose: the
status and fault body are part of the contract.
"""
from .runner import Ref

ROOT = {'username': 'root', 'password': ''}

SEQUENCE = [
    # ---- authentication -----------------------------------------------------
    ('login_wrong_password', 'login', {'username': 'root', 'password': 'wrong'}),
    ('login_unknown_user', 'login', {'username': 'nobody', 'password': 'x'}),
    ('login', 'login', ROOT),

    # ---- users --------------------------------------------------------------
    ('get_user_by_name', 'get_user_by_name', {'uname': 'root'}),
    ('add_user', 'add_user', {'user': {'username': 'golden user', 'password': 'pw', 'display_name': 'Golden'}}),
    ('get_username', 'get_username', {'uid': 1}),

    # ---- units and dimensions -----------------------------------------------
    ('get_dimension', 'get_dimension', {'dimension_id': 1}),
    ('get_unit', 'get_unit', {'unit_id': 1}),

    # ---- attributes ---------------------------------------------------------
    ('add_attribute', 'add_attribute', {'attr': {'name': 'Flow', 'dimension_id': 1}}),
    ('add_attributes', 'add_attributes', {'attrs': [{'name': 'Level'}, {'name': 'Volume'}]}),
    ('get_attributes', 'get_attributes', {}),
    ('get_attribute_by_name_and_dimension', 'get_attribute_by_name_and_dimension',
     {'name': 'Flow', 'dimension_id': 1}),

    # ---- projects -----------------------------------------------------------
    ('add_project', 'add_project', {'project': {'name': 'Golden project', 'description': 'for the corpus'}}),
    ('add_project_duplicate', 'add_project', {'project': {'name': 'Golden project'}}),
    ('get_project', 'get_project', {'project_id': Ref('add_project', 'id')}),
    ('get_project_missing', 'get_project', {'project_id': 99999}),
    ('get_project_no_arguments', 'get_project', {}),
    ('get_projects', 'get_projects', {}),
    ('update_project', 'update_project', {'project': {
        'id': Ref('add_project', 'id'), 'name': 'Golden project', 'description': 'updated'}}),

    # ---- networks, nodes, links, scenarios, data ----------------------------
    ('add_network', 'add_network', {'net': {
        'name': 'Golden network', 'description': 'd', 'project_id': Ref('add_project', 'id'),
        'nodes': [
            {'id': -1, 'name': 'n1', 'x': '1', 'y': '2',
             'attributes': [{'id': -1, 'attr_id': Ref('add_attribute', 'id'), 'attr_is_var': 'N'}]},
            {'id': -2, 'name': 'n2', 'x': '3', 'y': '4'}],
        'links': [{'id': -1, 'name': 'l1', 'node_1_id': -1, 'node_2_id': -2}],
        'scenarios': [{'name': 'base', 'description': 'base scenario', 'resourcescenarios': [
            {'resource_attr_id': -1,
             'dataset': {'type': 'scalar', 'name': 'ds1', 'value': '5', 'unit_id': 1,
                         'metadata': {'source': 'corpus'}}}]}]}}),
    ('get_network', 'get_network', {'network_id': Ref('add_network', 'id')}),
    ('get_network_no_data', 'get_network', {'network_id': Ref('add_network', 'id'), 'include_data': 'N'}),
    ('get_network_with_attributes', 'get_network',
     {'network_id': Ref('add_network', 'id'), 'include_attributes': 'Y'}),
    ('get_network_missing', 'get_network', {'network_id': 99999}),
    ('get_networks', 'get_networks', {'project_id': Ref('add_project', 'id')}),
    ('get_node', 'get_node', {'node_id': 1}),
    ('get_link', 'get_link', {'link_id': 1}),
    ('get_scenario', 'get_scenario', {'scenario_id': 1}),
    ('get_dataset', 'get_dataset', {'dataset_id': 1}),
    ('add_node', 'add_node', {'network_id': Ref('add_network', 'id'),
                              'node': {'name': 'n3', 'x': 5.0, 'y': 6.0, 'description': 'added'}}),
    ('update_node', 'update_node', {'node': {'id': 1, 'name': 'n1 renamed', 'x': 1.0, 'y': 2.0}}),

    # ---- templates (add_template is broken on the original server: it raises
    # "'Template' object has no attribute 'description'") ------------------
    ('get_templates', 'get_templates', {}),

    # ---- rules --------------------------------------------------------------
    ('add_rule', 'add_rule', {'rule': {'name': 'r1', 'description': 'a rule', 'value': 'x = 1',
                                       'ref_key': 'PROJECT', 'ref_id': Ref('add_project', 'id')}}),

    # ---- unknown function, session end --------------------------------------
    ('unknown_function', 'no_such_function', {}),
    ('logout', 'logout', {}),
    ('after_logout', 'get_projects', {}),
]
