"""
``POST /rpc/{function}`` with a JSON object body of named arguments, and
``GET /rpc/openapi.json``, ``POST /rpc/login``, ``POST /rpc/logout``.

The same routes as ``/api`` (see ``routes.py``: strict arguments, the function's
own defaults and result, ``{faultcode, faultstring}`` errors), served under their
own prefix: ``HYDRA_RPC_PREFIX`` / ``[hydra_server] rpc_prefix`` (default ``rpc``;
empty turns the route off).
"""
from . import routes


def build_routes(registry, settings):
    if not settings.rpc_prefix:
        return []
    return routes.build_routes(registry, settings, prefix_name=settings.rpc_prefix)
