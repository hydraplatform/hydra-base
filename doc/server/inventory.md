# hydra-server endpoint inventory

Generated from hydra-server (Spyne) and hydra_base.lib at the time of the rewrite. Plugin endpoints are excluded (being removed).

| | count |
|---|---|
| endpoints | 325 |
| identical name and parameters in hydra_base | 177 |
| same name, different parameters (reconcile) | 52 |
| no hydra_base function of that name (move into base) | 96 |

## Same name, different parameters

| server module | function | server params | hydra_base params |
|---|---|---|---|
| attributes | `add_attribute` | attr | attributes: attr, check_existing |
| attributes | `get_attribute_by_name_and_dimension` | name, dimension_id, project_id, network_id | attributes: name, dimension_id, network_id, project_id |
| attributes | `get_attributes` | network_id, project_id, include_global, include_hierarchy | attributes: network_id, project_id, include_global, include_network_attributes, include_hierarchy |
| attributes | `add_resource_attribute` | resource_type, resource_id, attr_id, is_var | attributes: resource_type, resource_id, attr_id, is_var, error_on_duplicate |
| attributes | `get_all_resource_attributes` | resource_type, resource_id, template_id | attributes: ref_key, network_id, template_id |
| attributes | `delete_duplicate_resourceattributes` |  | attributes: network_id |
| data | `add_dataset` | datatype, value, unit_id, metadata, name, flush | data: data_type, val, unit_id, metadata, name, flush |
| data | `search_datasets` | dataset_id, name, collection_name, data_type, dimension, unit, scenario_id, metadata_name, metadata_val, attr_id, type_id, unconnected, inc_metadata, inc_val, page_start, page_size | data: dataset_id, dataset_name, collection_name, data_type, unit_id, scenario_id, metadata_key, metadata_val, attr_id, type_id, unconnected, inc_metadata, inc_val, page_start, page_size |
| data | `bulk_insert_data` | bulk_data | data: data |
| data | `update_dataset` | id, name, datatype, value, unit_id, metadata | data: dataset_id, name, data_type, val, unit_id, metadata, flush |
| network | `add_network` | net | network: network |
| network | `get_network` | network_id, include_attributes, include_data, include_results, scenario_ids, template_id, include_non_template_attributes, include_metadata | network: network_id, include_attributes, include_data, include_results, scenario_ids, template_id, include_non_template_attributes, include_metadata, include_topology |
| network | `clone_network` | network_id, recipient_user_id, new_network_name, project_id, project_name, new_project, include_outputs, scenario_ids | network: network_id, recipient_user_id, new_network_name, new_network_description, project_id, project_name, new_project, include_outputs, scenario_ids, creator_is_owner |
| network | `update_network` | net, update_nodes, update_links, update_groups, update_scenarios | network: network, update_nodes, update_links, update_groups, update_scenarios |
| network | `update_node` | node | network: node, flush |
| network | `update_link` | link | network: link, flush |
| network | `set_link_status` | link_id, status_code | network: link_id, status |
| network | `get_attributes_for_resource` | network_id, scenario_id, resource_type, resource_ids, include_metadata | network: network_id, scenario_id, ref_key, ref_ids, include_metadata |
| network | `get_all_resource_data` | scenario_id, include_values, include_metadata, page_start, page_end | network: scenario_id, include_metadata, page_start, page_end, include_values |
| network | `get_all_resource_attributes_in_network` | attr_id, network_id | network: attr_id, network_id, include_resources |
| project | `get_project` | project_id | project: project_id, include_deleted_networks |
| project | `get_projects` | user_id | project: uid, include_shared_projects, projects_ids_list_filter, project_id |
| project | `get_networks` | project_id, include_data, include_attributes | network: network_ids |
| project | `clone_project` | project_id, recipient_user_id, new_project_name, new_project_description | project: project_id, recipient_user_id, new_project_name, new_project_description, creator_is_owner |
| rules | `add_rule` | rule, include_network_users | rules: rule |
| rules | `add_rules` | rule_list | rules: rules |
| rules | `get_resource_rules` | ref_key, ref_id, scenario_id | rules: ref_key, ref_id, summary |
| rules | `clone_rule` | rule_id, target_ref_key, target_ref_id, scenario_id_map | rules: rule_id, target_ref_key, target_ref_id |
| rules | `get_network_rules` | network_id, scenario_id, summary | rules: network_id, summary |
| scenario | `get_scenario` | scenario_id, get_parent_data, include_data, include_group_items, include_results | scenario: scenario_id, get_parent_data, include_data, include_group_items, include_results, include_only_results, include_metadata, include_attr |
| scenario | `get_scenarios` | scenario_ids | network: network_id |
| scenario | `get_scenario_by_name` | network_id, scenario_name, get_parent_data, include_data, include_group_items | network: network_id, scenario_name |
| scenario | `add_scenario` | network_id, scen | scenario: network_id, scenario |
| scenario | `update_scenario` | scen, update_data, update_groups | scenario: scenario, update_data, update_groups, flush |
| scenario | `create_child_scenario` | scenario_id, child_name | scenario: parent_scenario_id, child_name |
| scenario | `compare_scenarios` | scenario_id_1, scenario_id_2 | scenario: scenario_id_1, scenario_id_2, allow_different_networks, include_results |
| scenario | `delete_resourcedata` | scenario_id, resource_scenario | scenario: scenario_id, resource_scenario, quiet |
| scenario | `get_resource_data` | resource_type, resource_id, scenario_id, type_id, get_parent_data, include_inputs, include_outputs, include_data_types, exclude_data_types, include_values, include_data_type_values, exclude_data_type_values | scenario: ref_key, ref_id, scenario_id, type_id, expunge_session, get_parent_data, include_inputs, include_outputs, include_data_types, exclude_data_types, include_values, include_data_type_values, exclude_data_type_values |
| scenario | `copy_data_from_scenario` | resource_attr_ids, source_scenario_id, target_scenario_id | scenario: resource_attrs, source_scenario_id, target_scenario_id |
| sharing | `share_network` | network_id, usernames, read_only, share | sharing: network_id, usernames, read_only, share, is_admin |
| sharing | `share_project` | project_id, usernames, read_only, share | sharing: project_id, usernames, read_only, share, is_admin, flush |
| units | `get_unit_by_abbreviation` | unit_abbr | units: unit_abbreviation |
| units | `convert_units` | values, unit1, unit2 | units: values, source_measure_or_unit_abbreviation, target_measure_or_unit_abbreviation |
| units | `check_consistency` | unit, dimension | units: measure_or_unit_abbreviation, dimension |
| units | `convert_dataset` | dataset_id, to_unit | units: dataset_id, target_unit_abbreviation |
| users | `update_user_password` | user_id, new_password | users: new_pwd_user_id, new_password |
| users | `get_user_by_name` | username | users: uname |
| users | `delete_user` | user_id | users: deleted_user_id |
| users | `get_user_roles` | user_id | users: uid |
| users | `get_user_permissions` | user_id | users: uid |
| users | `inc_failed_login_attempts` | username | users: username, flush |
| users | `reset_failed_logins` | username | users: username, flush |

## No same-name hydra_base function

| server module | function | params |
|---|---|---|
| attributes | `add_attribute_no_checks` | attr |
| attributes | `add_attribute_no_checks` | attr |
| attributes | `get_all_attributes` |  |
| attributes | `delete_resourceattr` | resource_attr_id |
| attributes | `add_network_attribute` | network_id, attr_id, is_var |
| attributes | `add_network_attrs_from_type` | type_id, network_id |
| attributes | `get_network_attributes` | network_id, type_id |
| attributes | `add_node_attribute` | node_id, attr_id, is_var |
| attributes | `add_node_attrs_from_type` | type_id, node_id |
| attributes | `get_node_attributes` | node_id, type_id |
| attributes | `get_all_node_attributes` | network_id, template_id |
| attributes | `add_link_attribute` | link_id, attr_id, is_var |
| attributes | `add_link_attrs_from_type` | type_id, link_id |
| attributes | `get_link_attributes` | link_id, type_id |
| attributes | `get_all_link_attributes` | network_id, template_id |
| attributes | `add_group_attribute` | group_id, attr_id, is_var |
| attributes | `add_group_attrs_from_type` | type_id, group_id |
| attributes | `get_group_attributes` | group_id, type_id |
| attributes | `get_all_group_attributes` | network_id, template_id |
| data | `check_json` | json_string |
| network | `get_network_as_json` | network_id |
| network | `activate_network` | network_id |
| network | `activate_node` | node_id |
| network | `purge_node` | node_id, purge_data |
| network | `activate_link` | link_id |
| network | `purge_link` | link_id, purge_data |
| network | `purge_group` | group_id, purge_data |
| network | `activate_group` | group_id |
| network | `get_network_scenarios` | network_id |
| notes | `get_scenario_notes` | scenario_id |
| notes | `get_network_notes` | network_id |
| notes | `get_node_notes` | node_id |
| notes | `get_link_notes` | link_id |
| notes | `get_resourcegroup_notes` | group_id |
| notes | `get_project_notes` | project_id |
| notes | `add_scenario_note` | scenario_id, note |
| notes | `add_network_note` | network_id, note |
| notes | `add_project_note` | project_id, note |
| notes | `add_node_note` | node_id, note |
| notes | `add_link_note` | link_id, note |
| notes | `add_resourcegroup_note` | group_id, note |
| rules | `get_rules` | scenario_id |
| rules | `get_scenario_rules` | scenario_id |
| scenario | `delete_scenario` | scenario_id |
| scenario | `activate_scenario` | scenario_id |
| scenario | `get_node_data` | node_id, scenario_id, type_id, get_parent_data |
| scenario | `get_link_data` | link_id, scenario_id, type_id, get_parent_data |
| scenario | `get_network_data` | network_id, scenario_id, type_id, get_parent_data |
| scenario | `get_resourcegroup_data` | resourcegroup_id, scenario_id, type_id, get_parent_data |
| scenario | `get_node_attribute_data` | node_ids, attr_ids |
| service | `get_remote_session` | session_id |
| template | `import_template_xml` | template_xml, allow_update |
| template | `import_template_dict` | template_dict, allow_update |
| template | `import_template_json` | template_dict, allow_update |
| template | `get_matching_resource_types` | resource_type, resource_id |
| template | `assign_types_to_resources` | resource_types, template_id |
| template | `assign_type_to_resource` | type_id, resource_type, resource_id |
| template | `apply_template_to_network` | template_id, network_id |
| template | `remove_template_from_network` | network_id, template_id, remove_attrs |
| template | `remove_type_from_resource` | type_id, resource_type, resource_id |
| template | `add_template` | tmpl |
| template | `add_child_template` | parent_id, name, description |
| template | `update_template` | tmpl |
| template | `activate_template` | template_id |
| template | `deactivate_template` | template_id |
| template | `delete_template` | template_id, delete_resourcetypes |
| template | `get_templates` | load_all, include_inactive |
| template | `remove_attr_from_type` | type_id, attr_id |
| template | `get_template` | template_id |
| template | `get_template_as_dict` | template_id |
| template | `get_template_as_xml` | template_id |
| template | `get_template_by_name` | template_name |
| template | `add_templatetype` | templatetype |
| template | `clone_templatetype` | type_id |
| template | `add_child_templatetype` | parent_id, child_template_id |
| template | `update_templatetype` | templatetype |
| template | `delete_templatetype` | type_id, delete_resourcetypes, delete_children |
| template | `get_templatetype` | type_id |
| template | `get_templatetype_by_name` | template_id, type_name |
| template | `add_typeattr` | typeattr |
| template | `get_typeattr` | typeattr_id |
| template | `update_typeattr` | typeattr |
| template | `add_child_typeattr` | parent_id, child_template_id |
| template | `update_typeattr` | typeattr |
| template | `get_typeattr` | typeattr_id, include_parent_data |
| template | `add_child_typeattr` | parent_id, child_template_id |
| template | `delete_typeattr` | typeattr_id |
| template | `get_network_as_xml_template` | network_id |
| template | `validate_attr` | resource_attr_id, scenario_id, template_id |
| template | `validate_attrs` | resource_attr_ids, scenario_id, template_id |
| template | `validate_scenario` | scenario_id, template_id |
| template | `validate_network` | network_id, template_id, scenario_id |
| template | `check_type_compatibility` | type_1_id, type_2_id |
| template | `get_types_by_attr` | resource, template_id |
| units | `convert_unit` | value, unit1, unit2 |
| users | `whoami` |  |

## Identical

`update_attribute`, `delete_attribute`, `add_attributes`, `get_attribute_by_id`, `get_attributes_by_id`, `get_template_attributes`, `add_resource_attributes`, `update_resource_attribute`, `delete_resource_attribute`, `add_resource_attrs_from_type`, `get_resource_attributes`, `get_all_network_attributes`, `check_attr_dimension`, `set_attribute_mapping`, `delete_attribute_mapping`, `get_mappings_in_network`, `delete_mappings_in_network`, `get_node_mappings`, `check_attribute_mapping_exists`, `get_attribute_group`, `add_attribute_group`, `update_attribute_group`, `delete_attribute_group`, `get_network_attributegroup_items`, `get_group_attributegroup_items`, `get_attribute_item_groups`, `add_attribute_group_items`, `delete_attribute_group_items`, `delete_all_duplicate_attributes`, `get_datasets`, `get_dataset`, `clone_dataset`, `get_metadata`, `get_all_dataset_collections`, `add_dataset_to_collection`, `add_datasets_to_collection`, `remove_dataset_from_collection`, `check_dataset_in_collection`, `get_dataset_collection`, `delete_dataset_collection`, `get_dataset_collection_by_name`, `add_dataset_collection`, `get_collections_like_name`, `get_collection_datasets`, `delete_dataset`, `get_val_at_time`, `get_multiple_vals_at_time`, `get_vals_between_times`, `add_resourcegroup`, `delete_resourcegroup`, `update_resourcegroup`, `add_resourcegroupitem`, `delete_resourcegroupitem`, `get_network_by_name`, `network_exists`, `get_node`, `get_link`, `get_resourcegroup`, `delete_network`, `purge_network`, `set_network_status`, `get_network_extents`, `add_node`, `add_nodes`, `add_links`, `set_node_status`, `delete_node`, `add_link`, `delete_link`, `add_group`, `delete_group`, `set_group_status`, `validate_network_topology`, `get_resources_of_type`, `clean_up_network`, `get_all_node_data`, `get_all_link_data`, `get_all_group_data`, `apply_unit_to_network_rs`, `get_note`, `update_note`, `purge_note`, `add_project`, `update_project`, `get_project_hierarchy`, `get_project_attribute_data`, `get_project_by_name`, `set_project_status`, `delete_project`, `get_network_project`, `get_project_by_network_id`, `move_project`, `get_rule`, `update_rule`, `delete_rule`, `activate_rule`, `purge_rule`, `add_rule_type_definition`, `get_rules_of_type`, `get_rule_type_definitions`, `get_rule_type_definition`, `purge_rule_type_definition`, `set_rule_type`, `purge_scenario`, `set_scenario_status`, `clone_scenario`, `lock_scenario`, `unlock_scenario`, `get_dataset_scenarios`, `update_resourcedata`, `bulk_update_resourcedata`, `add_data_to_attribute`, `get_scenario_data`, `get_attribute_datasets`, `set_rs_dataset`, `get_resourcegroupitems`, `update_value_from_mapping`, `get_resource_scenario`, `delete_resource_scenarios`, `delete_resource_scenario`, `logout`, `login`, `unshare_network`, `unshare_project`, `set_project_permission`, `set_network_permission`, `hide_dataset`, `unhide_dataset`, `get_all_project_owners`, `get_all_network_owners`, `bulk_set_project_owners`, `bulk_set_network_owners`, `add_image`, `get_image`, `remove_image`, `add_file`, `get_file`, `remove_file`, `get_dimension`, `get_dimension_by_name`, `get_dimensions`, `get_empty_dimension`, `get_unit`, `get_units`, `get_dimension_by_unit_id`, `get_dimension_by_unit_measure_or_abbreviation`, `add_dimension`, `update_dimension`, `delete_dimension`, `add_unit`, `update_unit`, `delete_unit`, `is_global_dimension`, `is_global_unit`, `get_session_user`, `get_username`, `add_user`, `update_user_display_name`, `add_role`, `delete_role`, `add_perm`, `delete_perm`, `set_user_role`, `delete_user_role`, `set_role_perm`, `delete_role_perm`, `update_role`, `get_all_users`, `get_all_perms`, `get_all_roles`, `get_role`, `get_role_by_code`, `get_perm`, `get_perm_by_code`, `get_failed_login_count`, `get_max_login_attempts`, `get_remaining_login_attempts`
