"""
ASGI application factory.

    create_app(settings=None) -> ASGI app

* Calls ``hydra_base.api.load_api()`` once at start-up.
* Mounts ``legacy`` and ``rpc`` routes, the auth endpoints and a health check.
* Installs the ``transaction`` middleware and the error handler that maps
  exceptions with ``hydra_base.api.errors.to_fault``.
* Handlers are sync and run in a threadpool (hydra_base uses sync SQLAlchemy).

STATUS: interface only (issue: ASGI app).
"""


def create_app(settings=None):
    raise NotImplementedError
