"""
Compatibility route for existing clients (hydra-client-python, HWI).

    POST <json_path>   body: {"<function>": {<arguments>}}

Reproduces the Spyne server's contract: the same envelope, the cookies
``beaker.session.id`` / ``appname`` (``user_id`` is ignored), 'Y'/'N' flags,
JSON results, and errors as ``{"faultcode", "faultstring"}`` with a non-2xx
status. Validated by replaying the golden corpus (issue: golden corpus).

STATUS: interface only (issue: legacy route).
"""


def build_routes(registry):
    raise NotImplementedError
