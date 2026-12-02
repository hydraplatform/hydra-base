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


def warn_about(settings):
    """Log configuration that is risky for a deployed server (never the secrets themselves)."""
    from sqlalchemy.engine import make_url
    from .. import db
    if not settings.cookie_secure:
        log.warning("HYDRA_COOKIE_SECURE is not set: session cookies are sent over plain HTTP. "
                    "Set it to Y when the server is behind TLS.")
    if settings.admin_ui and not settings.cookie_secure:
        log.warning("The admin UI is enabled without a Secure session cookie.")
    if settings.trusted_proxy_hops == 0 and settings.login_max_failures:
        log.info("Login throttling uses the connection's address. Behind a reverse proxy set "
                 "HYDRA_TRUSTED_PROXY_HOPS, or every client will share the proxy's limit.")
    try:
        if make_url(db.hydra_db_url).username == 'root':
            log.warning("The database connection uses the MySQL root account; use a dedicated "
                        "least-privilege user (set HYDRA_DB_URL).")
    except Exception:
        pass


def create_app(settings=None, connect=True):
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route

    from .. import db
    from ..api import load_api
    from . import admin, legacy, ratelimit, routes as api_routes, rpc
    from .config import load_settings

    settings = settings or load_settings()
    registry = load_api()
    ratelimit.configure(settings.login_max_failures, settings.login_window)
    if connect:
        db.connect(settings.db_url)

    warn_about(settings)

    async def health(request):
        return JSONResponse({'status': 'ok', 'functions': len(registry)})

    routes = [Route('/health', health, methods=['GET'])]
    routes += api_routes.build_routes(registry, settings)
    routes += rpc.build_routes(registry, settings)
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
