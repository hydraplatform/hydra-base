"""
Compatibility route for existing clients (hydra-client-python, HWI).

    POST /<json_path>      body: {"<function>": {<arguments>}}

Reproduces the Spyne server's contract: the same envelope, the session in the
``beaker.session.id`` cookie (the ``user_id`` and ``appname`` cookies are
ignored; failing that, an ``Authorization: Bearer`` OAuth token, see
``bearer.py``), 'Y'/'N' flags, JSON results, and errors as
``{"faultcode", "faultstring"}`` with a non-2xx status.

``login``, ``logout`` and ``get_remote_session`` are served here from
``auth``; every other function comes from the registry.
"""
import json
import logging
import time

from starlette.concurrency import run_in_threadpool
from starlette.responses import Response

from ..api import adapter
from ..api.errors import (AuthenticationFailed, BadRequest, UnknownFunction, to_fault)
from . import auth, bearer, metrics
from .ratelimit import client_address
from .transaction import request_transaction

log = logging.getLogger(__name__)

AUTH_FUNCTIONS = ('login', 'logout', 'get_remote_session')


class JSONResult(Response):
    media_type = 'application/json'

    def render(self, content):
        return json.dumps(content, default=str).encode('utf-8')


def _fault_response(exc):
    fault = to_fault(exc)
    if fault.status >= 500:
        log.error("Request failed: %s", exc, exc_info=exc)
    else:
        log.info("Request rejected (%s): %s", fault.status, fault.faultstring)
    headers = {'Retry-After': str(fault.retry_after)} if fault.retry_after else None
    return JSONResult(fault.body(), status_code=fault.status, headers=headers)


def parse_envelope(raw: bytes):
    """Return ``(function_name, arguments)`` from a request body."""
    try:
        doc = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise BadRequest("The request body is not valid JSON")
    if not isinstance(doc, dict) or len(doc) != 1:
        raise BadRequest("The request body must be an object with one key, the function name")
    (name, args), = doc.items()
    return name, args


def _set_session_cookie(response, session_id, settings):
    response.set_cookie(auth.COOKIE_NAME, session_id, path='/', httponly=True,
                        samesite='lax', secure=settings.cookie_secure)


def _login_body(user_id, username):
    return {'user_id': user_id}  #the original LoginResponse had no other field


def _handle_auth(name, args, session_id, settings, client=None):
    """Serve login / logout / get_remote_session. Returns a Response."""
    if not isinstance(args, dict):
        raise BadRequest("%s: arguments must be an object" % name)

    if name == 'login':
        with request_transaction():
            user_id, username, new_session = auth.login(args.get('username'), args.get('password'), client)
        response = JSONResult(_login_body(user_id, username))
        _set_session_cookie(response, new_session, settings)
        return response

    if name == 'logout':
        #the argument only has to match the caller's own session
        target = args.get('session_id') or session_id
        if target == session_id:
            with request_transaction():
                auth.logout(session_id)
        response = JSONResult('OK')
        response.delete_cookie(auth.COOKIE_NAME, path='/')
        return response

    #get_remote_session
    remote_id = args.get('session_id')
    with request_transaction():
        found = auth.get_remote_session(remote_id)
    if found is None:
        return JSONResult(None)
    response = JSONResult(_login_body(*found))
    _set_session_cookie(response, remote_id, settings)
    return response


def _handle_api(entry, args, session_id, settings, name=None, bearer_token=None):
    start = time.time()
    with request_transaction():  #the session lookup is inside: it may refresh last_seen
        user_id = auth.current_user(session_id, bearer_token)[0] if entry.auth else None
        result = adapter.call(entry, args, user_id=user_id, legacy=True,
                              strict=settings.strict_arguments, name=name)
    log.info("%s took %.3fs", entry.name, time.time() - start)
    return JSONResult(result)


def _process(registry, settings, raw, session_id, client=None, bearer_token=None):
    """Runs in a worker thread. Always returns a Response."""
    start = time.time()
    name = '(invalid)'
    try:
        name, args = parse_envelope(raw)
        if name in AUTH_FUNCTIONS:
            response = _handle_auth(name, args, session_id, settings, client)
        else:
            entry = registry.get(name)
            if entry is None:
                requested, name = name, '(unknown)'
                raise UnknownFunction("Requested resource '{hydra.base}%s' not found" % requested)
            response = _handle_api(entry, args, session_id, settings, name=name, bearer_token=bearer_token)
    except Exception as exc:  #every failure becomes a fault response
        response = _fault_response(exc)
    metrics.record('legacy', name, response.status_code, time.time() - start)
    return response


async def read_body(request, limit):
    """Read the request body, refusing anything over ``limit`` bytes."""
    declared = request.headers.get('content-length')
    if declared is not None and declared.isdigit() and int(declared) > limit:
        raise BadRequest("Request body too large")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > limit:
            raise BadRequest("Request body too large")
    return bytes(body)


def make_endpoint(registry, settings):
    async def endpoint(request):
        try:
            body = await read_body(request, settings.max_body_bytes)
        except BadRequest as exc:
            return _fault_response(exc)
        session_id = request.cookies.get(auth.COOKIE_NAME)  #the legacy route takes sessions from the cookie only
        client = client_address(request, settings.trusted_proxy_hops)
        return await run_in_threadpool(_process, registry, settings, body, session_id, client,
                                       bearer.token_from_header(request.headers.get('authorization')))
    return endpoint


def build_routes(registry, settings):
    from starlette.routing import Route
    endpoint = make_endpoint(registry, settings)
    path = '/' + settings.json_path
    return [Route(path, endpoint, methods=['POST']),
            Route(path + '/', endpoint, methods=['POST'])]
