"""
Legacy convenience endpoints, declared as aliases of existing functions.

The old server had many endpoints that were a fixed-argument form of a
general hydra_base function, e.g. ``get_node_attributes(node_id, type_id)``
meaning ``get_resource_attributes('NODE', node_id, type_id)``. They are
declared here as data. The alias takes its signature from the target, so
when the target gains a parameter the alias gains it too, and there is no
wrapper to keep in sync.

    expose_alias('get_node_attributes', get_resource_attributes,
                 fixed={'ref_key': 'NODE'}, rename={'node_id': 'ref_id'})

``fixed``    target parameters given a constant (removed from the alias)
``rename``   {alias parameter name: target parameter name}
``post``     optional function applied to the result
Other keyword options are those of ``@expose`` (legacy_defaults, ...).
"""
import functools
import inspect

from .registry import registry, describe, RegistryError

_registered = False


def expose_alias(name, target, fixed=None, rename=None, post=None, **options):
    fixed = dict(fixed or {})
    rename = dict(rename or {})
    reverse = {v: k for k, v in rename.items()}   #target param -> alias param

    sig = inspect.signature(target)
    unknown = (set(fixed) | set(reverse)) - set(sig.parameters)
    if unknown:
        raise RegistryError("alias %s: %s not parameters of %s" %
                            (name, sorted(unknown), target.__name__))

    params = []
    for p in sig.parameters.values():
        if p.kind is inspect.Parameter.VAR_KEYWORD or p.name in fixed:
            continue
        params.append(p.replace(name=reverse.get(p.name, p.name),
                                kind=inspect.Parameter.POSITIONAL_OR_KEYWORD))
    #Required parameters must precede optional ones in a Signature
    params.sort(key=lambda p: p.default is not inspect.Parameter.empty)
    params.append(inspect.Parameter('kwargs', inspect.Parameter.VAR_KEYWORD))

    def alias(**kw):
        call = {rename.get(k, k): v for k, v in kw.items()}
        call.update(fixed)
        result = target(**call)
        return post(result) if post is not None else result

    alias.__signature__ = inspect.Signature(params)
    alias.__name__ = name
    alias.__qualname__ = name
    alias.__module__ = target.__module__
    alias.__doc__ = "Legacy alias of %s. %s" % (target.__name__, target.__doc__ or '')
    alias.__alias_of__ = target

    registry.register(describe(alias, name=name, **options))
    return alias


def register_aliases():
    """Declare every legacy alias. Safe to call more than once."""
    global _registered
    if _registered:
        return
    _registered = True

    from ..lib import attributes, network, notes, scenario, units

    #--- resource attributes -------------------------------------------------
    for key, label in (('NETWORK', 'network'), ('NODE', 'node'),
                       ('LINK', 'link'), ('GROUP', 'group')):
        id_name = '%s_id' % label
        expose_alias('add_%s_attribute' % label, attributes.add_resource_attribute,
                     fixed={'resource_type': key}, rename={id_name: 'resource_id'},
                     legacy_defaults={'is_var': 'N'})
        expose_alias('add_%s_attrs_from_type' % label, attributes.add_resource_attrs_from_type,
                     fixed={'resource_type': key}, rename={id_name: 'resource_id'})
        expose_alias('get_%s_attributes' % label, attributes.get_resource_attributes,
                     fixed={'ref_key': key}, rename={id_name: 'ref_id'})
        if key != 'NETWORK':
            expose_alias('get_all_%s_attributes' % label, attributes.get_all_resource_attributes,
                         fixed={'ref_key': key})

    expose_alias('get_all_attributes', attributes.get_attributes)
    expose_alias('delete_resourceattr', attributes.delete_resource_attribute)

    #--- status changes / purge ----------------------------------------------
    for fn, target in (
            ('activate_network', network.set_network_status),
            ('activate_node', network.set_node_status),
            ('activate_link', network.set_link_status),
            ('activate_group', network.set_group_status),
            ('activate_scenario', scenario.set_scenario_status)):
        expose_alias(fn, target, fixed={'status': 'A'})
    expose_alias('delete_scenario', scenario.set_scenario_status, fixed={'status': 'X'})

    for label, target in (('node', network.delete_node), ('link', network.delete_link),
                          ('group', network.delete_group)):
        expose_alias('purge_%s' % label, target,
                     legacy_defaults={'purge_data': True}, legacy_flags=('purge_data',))

    #--- scenario data for one resource --------------------------------------
    for key, wire_id in (('NODE', 'node_id'), ('LINK', 'link_id'),
                         ('NETWORK', 'network_id'), ('GROUP', 'resourcegroup_id')):
        label = {'GROUP': 'resourcegroup'}.get(key, key.lower())
        expose_alias('get_%s_data' % label, scenario.get_resource_data,
                     fixed={'ref_key': key}, rename={wire_id: 'ref_id'},
                     legacy_flags=('get_parent_data',))

    expose_alias('get_node_attribute_data', scenario.get_attribute_data,
                 post=lambda r: {'resourceattrs': r[0], 'resourcescenarios': r[1]})

    #--- notes ---------------------------------------------------------------
    for key, label in (('SCENARIO', 'scenario'), ('NETWORK', 'network'), ('NODE', 'node'),
                       ('LINK', 'link'), ('GROUP', 'resourcegroup'), ('PROJECT', 'project')):
        expose_alias('get_%s_notes' % label, notes.get_notes,
                     fixed={'ref_key': key}, rename={'%s_id' % label: 'ref_id'})
        expose_alias('add_%s_note' % label, notes.add_resource_note,
                     fixed={'ref_key': key}, rename={'%s_id' % label: 'ref_id'})

    #--- misc ----------------------------------------------------------------
    expose_alias('convert_unit', units.convert_units,
                 rename={'value': 'values', 'unit1': 'source_measure_or_unit_abbreviation',
                         'unit2': 'target_measure_or_unit_abbreviation'})
