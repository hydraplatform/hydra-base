"""
Endpoints for which the original hydra-server always answered the text ``'OK'``,
whatever the hydra_base function returned (usually nothing). Clients compare against it.

Generated from the original server's source: every endpoint whose body ends in
``return 'OK'``. ``logout`` is handled by the legacy route itself.
"""
LEGACY_OK = frozenset([
    'activate_group', 'activate_link', 'activate_network', 'activate_node', 'activate_rule',
    'activate_template', 'add_dataset_to_collection', 'add_datasets_to_collection', 'add_file',
    'add_image', 'apply_template_to_network', 'apply_unit_to_network_rs',
    'bulk_set_network_owners', 'bulk_set_project_owners', 'bulk_update_resourcedata',
    'check_attr_dimension', 'check_json', 'deactivate_template', 'delete_attribute',
    'delete_attribute_mapping', 'delete_dataset', 'delete_dataset_collection',
    'delete_dimension', 'delete_group', 'delete_link', 'delete_mappings_in_network',
    'delete_network', 'delete_node', 'delete_project', 'delete_resource_attribute',
    'delete_resource_scenario', 'delete_resource_scenarios', 'delete_resourceattr',
    'delete_resourcegroupitem', 'delete_rule', 'delete_template', 'delete_templatetype',
    'delete_unit', 'delete_user_role', 'hide_dataset', 'inc_failed_login_attempts',
    'purge_group', 'purge_link', 'purge_network', 'purge_node', 'purge_note', 'purge_rule',
    'purge_rule_type_definition', 'remove_dataset_from_collection', 'remove_file',
    'remove_image', 'remove_template_from_network', 'remove_type_from_resource',
    'reset_failed_logins', 'set_attribute_mapping', 'set_group_status', 'set_link_status',
    'set_network_permission', 'set_network_status', 'set_node_status', 'set_project_status',
    'share_network', 'share_project', 'unhide_dataset', 'unshare_network', 'unshare_project'
])
