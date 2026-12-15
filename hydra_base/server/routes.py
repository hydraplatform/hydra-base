"""
The current API: one route per exposed function.

    POST /api/<function>       body: {<arguments>}   (empty body = no arguments)
    POST /api/login            body: {"username", "password"} -> {user_id, username, session_id}
    POST /api/logout
    GET  /api/openapi.json     schema generated from the registry

The prefix (``api``) is ``HYDRA_API_PREFIX`` / ``[hydra_server] api_prefix``;
it may be empty to serve ``/<function>``.

Compared with the legacy route:
  * unknown arguments are rejected (400), never ignored
  * defaults are those of the hydra_base function (no legacy defaults or
    ignored names); the old parameter names (``legacy_params``) are still
    accepted so existing client code keeps working
  * the session is the ``beaker.session.id`` cookie or ``Authorization: Bearer <session_id>``;
    a Bearer value that is not a live session may be an OAuth token (see ``bearer.py``)
  * results are the bare JSON value; errors are ``{faultcode, faultstring}``

Routes are generated from the registry, so a new function appears here with
no other change. A function whose name collides with a server path is refused
at start-up.
"""
import json
import logging
import time

from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse
from starlette.routing import Route

from ..api import adapter
from ..api.errors import BadRequest
from . import auth, bearer, metrics
from .ratelimit import client_address
from .legacy import JSONResult, _fault_response, _set_session_cookie, read_body
from .transaction import request_transaction

log = logging.getLogger(__name__)

#always served here, so no API function may use these names
SERVER_NAMES = ('login', 'logout', 'openapi.json')


def reserved_names(settings):
    names = set(SERVER_NAMES)
    if not settings.api_prefix:  #sharing the root with the server's own paths
        names |= {'health', 'admin', settings.json_path}
        if settings.rpc_prefix:
            names.add(settings.rpc_prefix)
    return names


def check_names(registry, settings):
    if settings.api_prefix and settings.legacy_route and settings.api_prefix == settings.json_path:
        raise RuntimeError("api_prefix and json_path must differ")
    if settings.rpc_prefix and settings.rpc_prefix in (settings.api_prefix, settings.json_path if settings.legacy_route else None):
        raise RuntimeError("rpc_prefix must differ from api_prefix and json_path")
    clash = sorted(set(registry.names()) & reserved_names(settings))
    if clash:
        raise RuntimeError("API function name(s) clash with server paths: %s" % ', '.join(clash))


def _prefix(settings, name=None):
    name = settings.api_prefix if name is None else name
    return '/' + name if name else ''


def session_id_from(request):
    header = request.headers.get('authorization', '')
    if header.lower().startswith('bearer '):
        return header[7:].strip() or None
    return request.cookies.get(auth.COOKIE_NAME)


def bearer_token_from(request):
    """The OAuth bearer token to try if the session id is not a live session (see auth.current_user)."""
    return bearer.token_from_header(request.headers.get('authorization'))


def parse_args(raw):
    if not raw.strip():
        return {}
    try:
        args = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise BadRequest("The request body is not valid JSON")
    if args is None:
        return {}
    if not isinstance(args, dict):
        raise BadRequest("The request body must be a JSON object of named arguments")
    return args


def _call(entry, raw, session_id, bearer_token=None):
    start = time.time()
    try:
        args = parse_args(raw)
        with request_transaction():  #the session lookup is inside: it may refresh last_seen
            user_id = auth.current_user(session_id, bearer_token)[0] if entry.auth else None
            result = adapter.call(entry, args, user_id=user_id, legacy=False, strict=True)
        log.info("%s took %.3fs", entry.name, time.time() - start)
        response = JSONResult(result)
    except Exception as exc:
        response = _fault_response(exc)
    metrics.record('api', entry.name, response.status_code, time.time() - start)
    return response


def _login(raw, settings, client=None):
    try:
        args = parse_args(raw)
        with request_transaction():
            user_id, username, session_id = auth.login(args.get('username'), args.get('password'), client)
        response = JSONResult({'user_id': user_id, 'username': username, 'session_id': session_id})
        _set_session_cookie(response, session_id, settings)
        return response
    except Exception as exc:
        return _fault_response(exc)


def _logout(session_id):
    try:
        with request_transaction():
            auth.logout(session_id)
        response = JSONResult('OK')
        response.delete_cookie(auth.COOKIE_NAME, path='/')
        return response
    except Exception as exc:
        return _fault_response(exc)


def _function_endpoint(entry, settings):
    async def endpoint(request):
        try:
            raw = await read_body(request, settings.max_body_bytes)
        except BadRequest as exc:
            return _fault_response(exc)
        return await run_in_threadpool(_call, entry, raw, session_id_from(request), bearer_token_from(request))
    return endpoint


def build_openapi(registry, settings, prefix_name=None):
    prefix = _prefix(settings, prefix_name)
    fault = {'description': 'Error', 'content': {'application/json': {'schema': {
        'type': 'object', 'properties': {'faultcode': {'type': 'string'}, 'faultstring': {'type': 'string'}}}}}}
    paths = {}
    for entry in registry.entries():
        props, required = {}, []
        for p in entry.params:
            schema = {}
            if p.annotation:
                schema['description'] = 'Python type: %s' % p.annotation
            if p.required:
                required.append(p.name)
            else:
                try:
                    json.dumps(p.default)
                    schema['default'] = p.default
                except TypeError:
                    schema['default'] = repr(p.default)
            props[p.name] = schema
        body = {'type': 'object', 'properties': props, 'additionalProperties': False}
        if required:
            body['required'] = required
        op = {
            'operationId': entry.name,
            'summary': (entry.func.__doc__ or '').strip().split('\n')[0],
            'requestBody': {'required': bool(required), 'content': {'application/json': {'schema': body}}},
            'responses': {'200': {'description': 'The function result (JSON)'},
                          '400': fault, '401': fault, '403': fault, '404': fault, '500': fault},
        }
        if entry.auth:
            op['security'] = [{'sessionCookie': []}, {'bearer': []}]
        if entry.deprecated:
            op['deprecated'] = True
        paths['%s/%s' % (prefix, entry.name)] = {'post': op}
    return {
        'openapi': '3.0.3',
        'info': {'title': 'Hydra API', 'version': '1'},
        'paths': paths,
        'components': {'securitySchemes': {
            'sessionCookie': {'type': 'apiKey', 'in': 'cookie', 'name': auth.COOKIE_NAME},
            'bearer': {'type': 'http', 'scheme': 'bearer'}}},
    }


def build_routes(registry, settings, prefix_name=None):
    """Routes for ``prefix_name`` (default: the configured ``api_prefix``); ``rpc`` serves the same routes under its own prefix."""
    check_names(registry, settings)
    prefix = _prefix(settings, prefix_name)
    schema = build_openapi(registry, settings, prefix_name)

    async def login(request):
        try:
            raw = await read_body(request, 64 * 1024)
        except BadRequest as exc:
            return _fault_response(exc)
        return await run_in_threadpool(_login, raw, settings, client_address(request, settings.trusted_proxy_hops))

    async def logout(request):
        return await run_in_threadpool(_logout, session_id_from(request))

    async def openapi(request):
        return JSONResponse(schema)

    routes = [Route(prefix + '/login', login, methods=['POST']),
              Route(prefix + '/logout', logout, methods=['POST']),
              Route(prefix + '/openapi.json', openapi, methods=['GET'])]
    for entry in registry.entries():
        routes.append(Route('%s/%s' % (prefix, entry.name), _function_endpoint(entry, settings),
                            methods=['POST']))
    return routes
