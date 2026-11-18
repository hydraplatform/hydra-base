"""
ASGI application factory.

    create_app(settings=None, connect=True) -> Starlette app

* Calls ``hydra_base.api.load_api()`` once at start-up so the registry holds
  every exposed function.
* Connects to the database (unless ``connect=False``, e.g. when the caller has
  already connected).
* Mounts the /api/<function> routes, the legacy route (optional) and a health check. Handlers run each request in a
  worker thread with its own transaction.

Run with ``hydra-api-server run`` or
``uvicorn --factory hydra_base.server.app:create_app``.
"""
import logging

log = logging.getLogger(__name__)


def create_app(settings=None, connect=True):
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from .. import db
    from ..api import load_api
    from . import admin, legacy, routes as api_routes
    from .config import load_settings

    settings = settings or load_settings()
    registry = load_api()
    if connect:
        db.connect(settings.db_url)

    async def health(request):
        return JSONResponse({'status': 'ok', 'functions': len(registry)})

    routes = [Route('/health', health, methods=['GET'])]
    routes += api_routes.build_routes(registry, settings)
    if settings.admin_ui:
        routes += admin.build_routes(registry, settings)
    if settings.legacy_route:
        routes += legacy.build_routes(registry, settings)

    app = Starlette(routes=routes)
    app.state.registry = registry
    app.state.settings = settings
    log.info("hydra_base.server ready: %s functions, legacy route %s",
             len(registry), '/' + settings.json_path if settings.legacy_route else 'disabled')
    return app
