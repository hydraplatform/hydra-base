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
    ('get_user_by_name', 'get_user_by_name', {'username': 'root'}),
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

    # ---- the functions HWI, the job runners and hydra-client-python call ----
    # reads on what is already there
    ('get_all_attributes', 'get_all_attributes', {}),
    ('get_attribute_by_id', 'get_attribute_by_id', {'attr_id': Ref('add_attribute', 'id')}),
    ('get_attributes_by_id', 'get_attributes_by_id', {'attr_ids': [1, 2]}),
    ('get_dimensions', 'get_dimensions', {}),
    ('get_units', 'get_units', {}),
    ('get_all_users', 'get_all_users', {}),
    ('get_all_roles', 'get_all_roles', {}),
    ('get_role_by_code', 'get_role_by_code', {'role_code': 'admin'}),
    ('get_max_login_attempts', 'get_max_login_attempts', {}),
    ('get_all_network_attributes', 'get_all_network_attributes', {'network_id': Ref('add_network', 'id')}),
    ('get_network_attributes', 'get_network_attributes', {'network_id': Ref('add_network', 'id')}),
    ('get_resource_attributes', 'get_resource_attributes', {'ref_key': 'NODE', 'ref_id': 1}),
    ('get_resource_data', 'get_resource_data', {'resource_type': 'NODE', 'resource_id': 1, 'scenario_id': 1}),
    ('get_network_data', 'get_network_data', {'network_id': Ref('add_network', 'id'), 'scenario_id': 1}),
    ('get_node_data', 'get_node_data', {'node_id': 1, 'scenario_id': 1}),
    ('get_resource_scenario', 'get_resource_scenario', {'resource_attr_id': 1, 'scenario_id': 1}),
    ('network_exists', 'network_exists', {'project_id': Ref('add_project', 'id'), 'network_name': 'Golden network'}),
    ('get_network_extents', 'get_network_extents', {'network_id': Ref('add_network', 'id')}),
    ('get_all_network_owners', 'get_all_network_owners', {'network_ids': [Ref('add_network', 'id')]}),
    ('get_all_project_owners', 'get_all_project_owners', {'project_ids': [Ref('add_project', 'id')]}),
    ('get_project_hierarchy', 'get_project_hierarchy', {'project_id': Ref('add_project', 'id')}),
    ('get_project_by_network_id', 'get_project_by_network_id', {'network_id': Ref('add_network', 'id')}),
    ('get_resource_rules', 'get_resource_rules', {'ref_key': 'PROJECT', 'ref_id': Ref('add_project', 'id')}),
    ('get_rule_type_definitions', 'get_rule_type_definitions', {}),

    # writes
    ('add_link', 'add_link', {'network_id': Ref('add_network', 'id'),
                              'link': {'name': 'l2', 'node_1_id': 1, 'node_2_id': 3}}),
    ('update_link', 'update_link', {'link': {'id': 1, 'name': 'l1 renamed'}}),
    ('add_group', 'add_group', {'network_id': Ref('add_network', 'id'),
                                'group': {'name': 'g1', 'description': 'a group'}}),
    ('get_resourcegroup', 'get_resourcegroup', {'group_id': Ref('add_group', 'id')}),
    ('add_resource_attribute', 'add_resource_attribute', {
        'resource_type': 'NODE', 'resource_id': 2, 'attr_id': Ref('add_attribute', 'id'), 'is_var': 'N'}),
    ('update_attribute', 'update_attribute', {'attr': {
        'id': Ref('add_attribute', 'id'), 'name': 'Flow', 'dimension_id': 1, 'description': 'updated'}}),
    ('add_dimension', 'add_dimension', {'dimension': {'name': 'Golden dimension'}}),
    ('add_unit', 'add_unit', {'unit': {'name': 'golden unit', 'abbreviation': 'gu', 'lf': 1, 'cf': 0,
                                       'dimension_id': Ref('add_dimension', 'id'), 'description': 'a unit'}}),
    ('add_dataset', 'add_dataset', {'datatype': 'descriptor', 'value': '007', 'name': 'ds descriptor',
                                    'unit_id': None, 'metadata': '{}'}),
    ('add_scenario', 'add_scenario', {'network_id': Ref('add_network', 'id'),
                                      'scen': {'name': 's2', 'description': 'second', 'resourcescenarios': []}}),
    ('update_scenario', 'update_scenario', {'scen': {'id': Ref('add_scenario', 'id'), 'name': 's2',
                                                         'description': 'second, updated',
                                                         'resourcescenarios': []}}),
    ('create_child_scenario', 'create_child_scenario', {'scenario_id': 1, 'child_name': 'child'}),
    ('clone_scenario', 'clone_scenario', {'scenario_id': 1}),
    ('compare_scenarios', 'compare_scenarios', {'scenario_id_1': 1, 'scenario_id_2': Ref('create_child_scenario', 'id')}),
    ('lock_scenario', 'lock_scenario', {'scenario_id': Ref('create_child_scenario', 'id')}),
    ('unlock_scenario', 'unlock_scenario', {'scenario_id': Ref('create_child_scenario', 'id')}),
    ('set_scenario_status', 'set_scenario_status', {'scenario_id': Ref('create_child_scenario', 'id'), 'status': 'X'}),
    ('update_network', 'update_network', {'net': {
        'id': Ref('add_network', 'id'), 'name': 'Golden network', 'description': 'updated',
        'project_id': Ref('add_project', 'id')}}),
    ('update_rule', 'update_rule', {'rule': {'id': Ref('add_rule', 'id'), 'name': 'r1',
                                             'description': 'updated', 'value': 'x = 2',
                                             'ref_key': 'PROJECT', 'ref_id': Ref('add_project', 'id')}}),
    ('add_rule_type_definition', 'add_rule_type_definition', {
        'ruletypedefinition': {'name': 'golden rule type', 'code': 'GRT'}}),
    ('share_project', 'share_project', {'project_id': Ref('add_project', 'id'),
                                        'usernames': ['golden user'], 'read_only': 'N', 'share': 'N'}),
    ('unshare_project', 'unshare_project', {'project_id': Ref('add_project', 'id'),
                                            'usernames': ['golden user']}),
    ('share_network', 'share_network', {'network_id': Ref('add_network', 'id'),
                                        'usernames': ['golden user'], 'read_only': 'N', 'share': 'N'}),
    ('unshare_network', 'unshare_network', {'network_id': Ref('add_network', 'id'),
                                            'usernames': ['golden user']}),
    ('clone_network', 'clone_network', {'network_id': Ref('add_network', 'id'),
                                        'new_network_name': 'Golden clone'}),
    ('clone_project', 'clone_project', {'project_id': Ref('add_project', 'id'),
                                        'new_project_name': 'Golden project clone'}),

    # deletes and status changes, last
    ('set_network_status', 'set_network_status', {'network_id': Ref('clone_network', ''), 'status': 'X'}),
    ('set_project_status', 'set_project_status', {'project_id': Ref('clone_project', ''), 'status': 'X'}),
    ('delete_link', 'delete_link', {'link_id': Ref('add_link', 'id'), 'purge_data': 'Y'}),
    ('delete_node', 'delete_node', {'node_id': 3, 'purge_data': 'Y'}),
    ('delete_scenario', 'delete_scenario', {'scenario_id': Ref('create_child_scenario', 'id')}),
    ('delete_rule', 'delete_rule', {'rule_id': Ref('add_rule', 'id')}),
    ('delete_network', 'delete_network', {'network_id': Ref('clone_network', ''), 'purge_data': 'Y'}),
    ('delete_project', 'delete_project', {'project_id': Ref('clone_project', '')}),

    # ---- unknown function, session end --------------------------------------
    ('unknown_function', 'no_such_function', {}),
    ('logout', 'logout', {}),
    ('after_logout', 'get_projects', {}),
]
