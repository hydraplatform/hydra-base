"""
API manifest: a stable, diffable description of the exposed API.

The manifest is generated from the registry and committed as
``hydra_base/api/api-manifest.json``. CI regenerates it and compares: any
removed function or parameter, changed default, or new required parameter is
a breaking change and fails unless declared via ``@expose(legacy_params=...)``
or ``aliases``. Additions are allowed and simply update the committed file.
"""
import json

from .registry import Registry, registry as default_registry

MANIFEST_VERSION = 1


def build_manifest(reg: Registry = None) -> dict:
    reg = reg or default_registry
    functions = {}
    for e in reg.entries():
        functions[e.name] = {
            'params': [
                {'name': p.name, 'required': p.required, 'default': _jsonable(p.default)}
                for p in e.params
            ],
            'auth': e.auth,
            'aliases': list(e.aliases),
            'legacy_params': dict(e.legacy_params),
            'legacy_defaults': {k: _jsonable(v) for k, v in e.legacy_defaults.items()},
            'legacy_ignored': list(e.legacy_ignored),
            'legacy_flags': list(e.legacy_flags),
            'unsupported': list(e.unsupported),
            'deprecated': e.deprecated,
        }
    return {'manifest_version': MANIFEST_VERSION, 'functions': functions}


def dumps(manifest: dict) -> str:
    return json.dumps(manifest, indent=2, sort_keys=True) + '\n'


def breaking_changes(old: dict, new: dict) -> list:
    """
    Return human-readable breaking changes going from ``old`` to ``new``.
    Empty list means the change is backwards compatible.
    """
    problems = []
    new_fns = new['functions']
    for name, o in old['functions'].items():
        n = new_fns.get(name)
        if n is None:
            #A removed name is fine if it is still served as an alias
            if not any(name in f['aliases'] for f in new_fns.values()):
                problems.append("removed function: %s" % name)
            continue
        old_params = {p['name']: p for p in o['params']}
        new_params = {p['name']: p for p in n['params']}
        legacy = n['legacy_params']
        for pname, op in old_params.items():
            if pname not in new_params and pname not in legacy:
                problems.append("%s: parameter removed or renamed: %s" % (name, pname))
            elif pname in new_params and op['default'] != new_params[pname]['default']:
                problems.append("%s: default of %s changed %r -> %r" %
                                (name, pname, op['default'], new_params[pname]['default']))
            elif pname in new_params and new_params[pname]['required'] and not op['required']:
                #f(a=None) -> f(a) keeps the recorded default as None, but callers that omit a now fail
                problems.append("%s: optional parameter %s became required" % (name, pname))
        for pname, np in new_params.items():
            if pname not in old_params and np['required'] and pname not in legacy.values():
                problems.append("%s: new required parameter: %s" % (name, pname))
    return problems


def _jsonable(value):
    try:
        json.dumps(value)
        return value
    except TypeError:
        return repr(value)


def main(argv=None):
    """``python -m hydra_base.api.manifest [--write | --check]``"""
    import argparse
    import os
    import sys
    from .registry import load_api

    ap = argparse.ArgumentParser(description=main.__doc__)
    ap.add_argument('--write', action='store_true', help='write the committed manifest')
    ap.add_argument('--check', action='store_true', help='fail if the manifest is out of date')
    args = ap.parse_args(argv)

    path = os.path.join(os.path.dirname(__file__), 'api-manifest.json')
    current = build_manifest(load_api())
    if args.write:
        with open(path, 'w') as f:
            f.write(dumps(current))
        return 0
    if args.check:
        with open(path) as f:
            committed = json.load(f)
        problems = breaking_changes(committed, current)
        for p in problems:
            print('BREAKING:', p, file=sys.stderr)
        if problems:
            return 1
        if committed != current:
            print('api-manifest.json is out of date: run python -m hydra_base.api.manifest --write',
                  file=sys.stderr)
            return 2
        return 0
    print(dumps(current), end='')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
