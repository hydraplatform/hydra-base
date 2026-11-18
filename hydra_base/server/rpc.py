"""
New route: ``POST /rpc/{function}`` with a JSON object body of named
arguments, plus an OpenAPI document generated from the registry
(issue: OpenAPI and /rpc).

STATUS: interface only.
"""


def build_routes(registry):
    raise NotImplementedError
