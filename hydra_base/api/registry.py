"""
Registry of the hydra_base functions which form the remote (public) API.

A function is part of the remote API only if it is decorated with ``@expose``.
Nothing is exposed implicitly, so internal helpers (``login_user``,
``get_session_user`` ...) can never become reachable over the network just
because they are importable from ``hydra_base``.

``@expose`` does not wrap the function: it records the function's signature
and returns it unchanged, so calling it directly (e.g. from
``JSONConnection``) behaves exactly as before. It must be applied outermost,
above ``@required_perms``::

    @expose
    @required_perms('get_project')
    def get_project(project_id, include_deleted_networks=False, **kwargs):
        ...

The server builds its routes from this registry using the recorded
signatures, so a parameter added to a function in hydra_base is immediately
available remotely with no wrapper to update.
"""
import inspect
import importlib
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

#Parameters supplied by the server from the authenticated session, never
#accepted from a client request.
SERVER_SUPPLIED = ('user_id',)

#Modules containing functions that may be exposed. Importing them runs their
#@expose decorators and so populates the registry.
API_MODULES = (
    'attributes', 'data', 'groups', 'network', 'notes', 'project', 'rules',
    'scenario', 'sharing', 'static', 'template', 'units', 'users',
)

_MISSING = inspect.Parameter.empty


class _SessionUser:
    """Sentinel for legacy_defaults: 'the authenticated caller's user id'."""
    def __repr__(self):
        return '<session user>'


SESSION_USER = _SessionUser()


@dataclass(frozen=True)
class Param:
    """One client-settable parameter of an exposed function."""
    name: str
    required: bool
    default: Any = None
    annotation: Optional[str] = None


@dataclass(frozen=True)
class ExposedFunction:
    """A registered public function and what the server needs to know about it."""
    name: str                     #name used on the wire
    func: Callable
    module: str
    params: Tuple[Param, ...]     #excludes **kwargs and server-supplied params
    accepts_user_id: bool         #has **kwargs or an explicit user_id param
    auth: bool = True             #False only for e.g. login
    aliases: Tuple[str, ...] = () #other wire names for the same function
    legacy_params: Mapping[str, str] = field(default_factory=dict)
    #  maps an old wire parameter name -> current parameter name
    legacy_defaults: Mapping[str, Any] = field(default_factory=dict)
    #  values the legacy route supplies when a client omits a parameter, where
    #  the old server's default differs from the function's own default
    legacy_ignored: Tuple[str, ...] = ()
    #  parameters the old server accepted but did not use; accepted and dropped
    unsupported: Tuple[str, ...] = ()
    #  parameters the old server declared but that never worked and no longer
    #  exist: always rejected, even where unknown arguments are ignored
    legacy_flags: Tuple[str, ...] = ()
    #  parameters the legacy route converts from 'Y'/'N' to bool even though
    #  the function's own default is not a bool
    deprecated: Optional[str] = None  #message, if the function is deprecated

    @property
    def param_names(self) -> Tuple[str, ...]:
        return tuple(p.name for p in self.params)


class RegistryError(Exception):
    pass


class Registry:
    def __init__(self):
        self._by_name: Dict[str, ExposedFunction] = {}

    def register(self, entry: ExposedFunction):
        for wire_name in (entry.name,) + entry.aliases:
            existing = self._by_name.get(wire_name)
            if existing is not None and existing.func is not entry.func:
                raise RegistryError(
                    "API name %r is already registered to %s.%s" %
                    (wire_name, existing.module, existing.func.__name__))
            self._by_name[wire_name] = entry
        return entry

    def get(self, name: str) -> Optional[ExposedFunction]:
        return self._by_name.get(name)

    def names(self):
        """All wire names, including aliases, sorted."""
        return sorted(self._by_name)

    def entries(self):
        """Each distinct function once, sorted by canonical name."""
        return sorted({id(e): e for e in self._by_name.values()}.values(),
                      key=lambda e: e.name)

    def clear(self):
        self._by_name.clear()

    def __len__(self):
        return len(self.entries())

    def __contains__(self, name):
        return name in self._by_name


registry = Registry()


def get_registry() -> Registry:
    return registry


def describe(func: Callable, **options) -> ExposedFunction:
    """Build an ExposedFunction from a function's signature (no registration)."""
    sig = inspect.signature(func)  #follows __wrapped__ through decorators
    params = []
    has_var_kw = False
    explicit_user_id = False
    for p in sig.parameters.values():
        if p.kind is inspect.Parameter.VAR_KEYWORD:
            has_var_kw = True
            continue
        if p.kind is inspect.Parameter.VAR_POSITIONAL:
            raise RegistryError(
                "%s: *args is not supported on exposed functions" % func.__name__)
        if p.name in SERVER_SUPPLIED:
            explicit_user_id = explicit_user_id or p.name == 'user_id'
            continue
        annotation = None
        if p.annotation is not _MISSING:
            annotation = getattr(p.annotation, '__name__', str(p.annotation))
        params.append(Param(
            name=p.name,
            required=p.default is _MISSING,
            default=None if p.default is _MISSING else p.default,
            annotation=annotation,
        ))

    name = options.pop('name', None) or func.__name__
    entry = ExposedFunction(
        name=name,
        func=func,
        module=func.__module__,
        params=tuple(params),
        accepts_user_id=has_var_kw or explicit_user_id,
        auth=options.pop('auth', True),
        aliases=tuple(options.pop('aliases', ())),
        legacy_params=dict(options.pop('legacy_params', None) or {}),
        legacy_defaults=dict(options.pop('legacy_defaults', None) or {}),
        legacy_ignored=tuple(options.pop('legacy_ignored', ())),
        legacy_flags=tuple(options.pop('legacy_flags', ())),
        unsupported=tuple(options.pop('unsupported', ())),
        deprecated=options.pop('deprecated', None),
    )
    if options:
        raise TypeError("Unknown @expose options: %s" % ', '.join(sorted(options)))

    unknown = set(entry.legacy_params.values()) - set(entry.param_names)
    if unknown:
        raise RegistryError("%s: legacy_params refer to unknown parameters %s" %
                            (name, sorted(unknown)))
    unknown = set(entry.legacy_flags) - set(entry.param_names)
    if unknown:
        raise RegistryError("%s: legacy_flags refer to unknown parameters %s" %
                            (name, sorted(unknown)))
    clash = set(entry.legacy_ignored) & set(entry.param_names)
    if clash:
        raise RegistryError("%s: legacy_ignored overlaps real parameters %s" %
                            (name, sorted(clash)))
    unknown = set(entry.legacy_defaults) - set(entry.param_names)
    if unknown:
        raise RegistryError("%s: legacy_defaults refer to unknown parameters %s" %
                            (name, sorted(unknown)))
    if entry.auth and not entry.accepts_user_id:
        raise RegistryError(
            "%s: authenticated functions must accept user_id (add **kwargs)" % name)
    return entry


def expose(func=None, **options):
    """
    Mark a function as part of the remote API. Usable bare (``@expose``) or
    with options (``@expose(auth=False)``).

    Options:
        name:          wire name, if different from the function name
        auth:          require an authenticated session (default True)
        aliases:       extra wire names for the same function
        legacy_params: {old_wire_param: current_param} for renamed parameters
        legacy_defaults: {param: value} supplied by the legacy route when the
                       client omits it, if the old server's default differs
                       (SESSION_USER means the authenticated caller)
        legacy_ignored: parameter names the old server accepted and ignored
        legacy_flags:  parameters converted from 'Y'/'N' to bool on the legacy route
        unsupported:   parameter names that are always rejected (never worked)
        deprecated:    message; the server may warn callers
    """
    def register(f):
        registry.register(describe(f, **dict(options)))
        return f

    if func is not None and callable(func):
        return register(func)
    return register


def load_api(modules=API_MODULES) -> Registry:
    """Import the API modules so every @expose decorator has run."""
    for mod in modules:
        importlib.import_module('hydra_base.lib.%s' % mod)
    from .aliases import register_aliases
    register_aliases()
    return registry
