"""
Call adapter: turns a wire request into a call on a hydra_base function, and
the result back into JSON-ready data.

Shared by the server and by hydra-client-python's local ``JSONConnection`` so
that local and remote calls behave identically.

Argument rules (``bind_arguments``):
    * payload is a dict of named arguments, or a list of positional ones
    * names are checked against the registry signature; unknown names are
      rejected (or, in non-strict mode, ignored), never forwarded
    * ``user_id`` (and any other server-supplied name) is dropped from the
      payload and set from the authenticated session
    * ``legacy_params`` rename old names (applied before server-supplied names
      are dropped); ``legacy_defaults`` fill omitted parameters, and
      ``legacy_ignored`` names are accepted and dropped, on the legacy route
    * parameters whose default is a bool accept 'Y'/'N' (what the legacy
      client sends) as well as JSON booleans
    * dicts become JSONObject, lists of dicts become lists of JSONObject

Results are the full objects hydra_base returns (no Spyne-style trimming).
Decimal and datetime encodings follow the golden corpus.
"""
import datetime
import decimal
import enum
import logging

from .errors import AuthenticationFailed, BadRequest
from .registry import ExposedFunction, SERVER_SUPPLIED, SESSION_USER

log = logging.getLogger(__name__)

_TRUE = ('y', 'yes', 'true', '1')
_FALSE = ('n', 'no', 'false', '0')


def _to_bool(name, value):
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        v = value.strip().lower()
        if v in _TRUE:
            return True
        if v in _FALSE:
            return False
    raise BadRequest("Parameter %r must be a boolean or 'Y'/'N', got %r" % (name, value))


def _to_json_object(value):
    #Imported lazily: hydra_base.lib.objects pulls in the storage adapters.
    from ..lib.objects import JSONObject
    if isinstance(value, JSONObject):
        return value
    if isinstance(value, dict):
        return JSONObject(value)
    if isinstance(value, (list, tuple)):
        return [_to_json_object(v) if isinstance(v, (dict, list, tuple)) else v
                for v in value]
    return value


def bind_arguments(entry: ExposedFunction, payload, user_id=None, legacy=True, strict=True) -> tuple:
    """
    Validate a wire payload against ``entry``'s signature and return
    ``(args, kwargs)`` ready to call ``entry.func``.

    With ``strict=False`` argument names the function does not have are
    ignored (and logged), as the old Spyne server did. Names listed in
    ``entry.unsupported`` are rejected in either mode.
    """
    if payload is None:
        payload = {}

    if isinstance(payload, (list, tuple)):
        if len(payload) > len(entry.params):
            raise BadRequest("%s takes at most %d arguments, got %d" %
                             (entry.name, len(entry.params), len(payload)))
        payload = {p.name: v for p, v in zip(entry.params, payload)}
    elif not isinstance(payload, dict):
        raise BadRequest("%s: arguments must be an object or a list" % entry.name)

    named = {}
    for key, value in payload.items():
        #Renames come first: on a few legacy endpoints a wire parameter called
        #user_id names a *target* user, and maps to a differently named parameter.
        if key in entry.legacy_params:
            target = entry.legacy_params[key]
        elif key in SERVER_SUPPLIED or (legacy and key in entry.legacy_ignored):
            continue  #never accepted from a client / accepted and unused
        else:
            target = key
        if key in entry.unsupported:
            raise BadRequest("%s: parameter %r is not supported" % (entry.name, key))
        if target not in entry.param_names:
            if strict:
                raise BadRequest("%s: unknown parameter %r" % (entry.name, key))
            log.warning("%s: ignoring unknown parameter %r", entry.name, key)
            continue
        if target in named:
            raise BadRequest("%s: parameter %r given twice" % (entry.name, target))
        named[target] = value

    if legacy:
        for key, value in entry.legacy_defaults.items():
            if key not in named:
                named[key] = value

    missing = [p.name for p in entry.params if p.required and p.name not in named]
    if missing:
        raise BadRequest("%s: missing required parameter(s): %s" %
                         (entry.name, ', '.join(missing)))

    by_name = {p.name: p for p in entry.params}
    flags = set(entry.legacy_flags) if legacy else set()
    kwargs = {}
    for name, value in named.items():
        if value is SESSION_USER:
            if user_id is None:
                raise AuthenticationFailed()
            value = user_id
        elif isinstance(by_name[name].default, bool) or name in flags:
            value = _to_bool(name, value)
        else:
            value = _to_json_object(value)
        kwargs[name] = value

    if entry.accepts_user_id:
        if user_id is None and entry.auth:
            raise AuthenticationFailed()
        kwargs['user_id'] = user_id
    return (), kwargs


_NEVER_EMITTED = frozenset(['password'])


def _scrub(value):
    """Drop the stored password hash from a result (the original server returned it from add_user)."""
    if isinstance(value, dict):
        return {k: _scrub(v) for k, v in value.items() if k not in _NEVER_EMITTED}
    if isinstance(value, list):
        return [_scrub(v) for v in value]
    return value


def prepare_result(result):
    """Convert a function's return value into JSON-serialisable data. PROVISIONAL."""
    if result is None or isinstance(result, (bool, int, float, str)):
        return result
    if isinstance(result, decimal.Decimal):
        return str(result)
    if isinstance(result, (datetime.datetime, datetime.date)):
        return str(result)  #'2026-11-18 17:46:18', as the original server wrote it
    if isinstance(result, bytes):
        return result.decode('utf-8', 'replace')
    if isinstance(result, enum.Enum):
        return result.value
    if hasattr(result, '_asdict') and not isinstance(result, dict):
        return prepare_result(result._asdict())  #SQLAlchemy rows and named tuples
    if isinstance(result, dict):
        return {k if isinstance(k, str) else str(k): prepare_result(v)
                for k, v in result.items()}
    if isinstance(result, (list, tuple, set, frozenset)):
        return [prepare_result(v) for v in result]
    if hasattr(result, '_sa_instance_state'):
        from ..lib.objects import JSONObject, Dataset
        #a dataset's value is text; JSONObject would turn '007' into 7
        wrapper = Dataset if getattr(result, '__tablename__', '').lower() == 'tdataset' else JSONObject
        return prepare_result(wrapper(result))
    return prepare_result(dict(vars(result))) if hasattr(result, '__dict__') else str(result)


def call(entry: ExposedFunction, payload, user_id=None, legacy=True, strict=True, name=None):
    """
    bind_arguments -> entry.func(...) -> prepare_result.

    Results are the full objects hydra_base returns, not the trimmed Spyne
    types the original server serialised through. On the legacy route the
    stored password hash is removed. ``name`` is accepted for callers that
    pass the wire name; it only matters for the endpoints that answer 'OK'.
    """
    args, kwargs = bind_arguments(entry, payload, user_id=user_id, legacy=legacy, strict=strict)
    result = entry.func(*args, **kwargs)
    if legacy:
        from .legacy_ok import LEGACY_OK
        if (name or entry.name) in LEGACY_OK:
            return 'OK'
        return _scrub(prepare_result(result))
    return prepare_result(result)
