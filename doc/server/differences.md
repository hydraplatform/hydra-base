# Differences from the old hydra-server

Where the new server deliberately behaves differently from the Spyne server.

## Endpoints that never worked, now fixed

* `search_datasets`: the old wrapper passed 16 positional arguments to a
  function taking 15 in a different order, so every call raised `TypeError`.
  It is now served with the hydra_base signature. The old names `name` and
  `metadata_name` are accepted. The old `dimension` and `unit` filters never
  worked and do not exist in hydra_base: a request that sends them is
  rejected with 400, not silently ignored.
  hydra_base also had three defects, fixed on master: hidden datasets were
  returned to every user, `inc_metadata='Y'` raised an error, and combining
  `scenario_id`, `attr_id` and `type_id` produced an ambiguous query.
* `delete_duplicate_resourceattributes`: now accepts an optional `network_id`
  to limit the clean-up to one network. With no argument it still runs over
  every network in the database.

## Endpoints not migrated

* Plugins, SOAP, JSONP and HTTP-RPC.
* `add_attribute_no_checks`, `check_json`, `get_network_scenarios`,
  `get_rules`, `get_scenario_rules`: the old server called hydra_base
  functions that do not exist, so these always failed.
* `get_network_as_json`: returned `json.dumps(str(network))`, which is not
  usable JSON.

## Behaviour kept for compatibility

* Defaults of the old server are applied on the legacy route when a client
  omits a parameter (`legacy_defaults`), including defaults that differ from
  hydra_base's own, e.g. `get_network` omits attributes and results but
  includes data, and `delete_resourcegroup` and the `purge_*` endpoints
  default `purge_data` to 'Y'.
* Parameters the old server accepted but ignored are still accepted and
  dropped (`legacy_ignored`), e.g. `add_rule(include_network_users)`.
* Where a wire parameter named `user_id` means a *target* user
  (`delete_user`, `update_user_password`, `get_user_roles`,
  `get_user_permissions`, `get_projects`) it is mapped to that function's
  target parameter; the caller's identity always comes from the session.
