"""
Server settings. Values come from environment variables first, then the
``[hydra_server]`` section of hydra.ini. Secrets (the database URL) are read
only from the environment or the existing hydra.ini ``[mysqld] url`` and have
no defaults here.

Environment variables:
    HYDRA_DB_URL          database URL (default: hydra.ini [mysqld] url)
    HYDRA_SERVER_HOST     default hydra.ini [hydra_server] domain, else 127.0.0.1
    HYDRA_SERVER_PORT     default hydra.ini [hydra_server] port, else 8080
    HYDRA_JSON_PATH       default hydra.ini [hydra_server] json_path, else json
    HYDRA_API_PREFIX      path prefix of the /<prefix>/<function> routes (default api; empty for none)
    HYDRA_RPC_PREFIX      path prefix of the same routes under /rpc (default rpc; empty to turn off)
    HYDRA_LOGIN_MAX_FAILURES  failed logins per client address per window before 429 (default 10; 0 = off)
    HYDRA_LOGIN_WINDOW        window in seconds (default 300)
    HYDRA_TRUSTED_PROXY_HOPS  reverse proxies in front of the server whose X-Forwarded-For is trusted (default 0)
    HYDRA_ADMIN_UI        'Y' to serve the administrator pages at /admin (default N)
    HYDRA_LEGACY_ROUTE    'N' to disable the legacy {func: args} route entirely (default Y)
    HYDRA_MAX_BODY_BYTES  default 200 MB
    HYDRA_COOKIE_SECURE   'Y' to mark the session cookie Secure (use behind TLS)
    HYDRA_STRICT_ARGUMENTS 'Y' to reject (not ignore) unknown arguments on the legacy route
"""
import os
from dataclasses import dataclass, field
from typing import Optional

DEFAULT_MAX_BODY = 200 * 1024 * 1024


def _config(section, option, default):
    from .. import config
    try:
        value = config.get(section, option, default)
    except Exception:
        value = default
    return default if value is None else value


@dataclass
class Settings:
    db_url: Optional[str] = None
    host: str = '127.0.0.1'
    port: int = 8080
    json_path: str = 'json'
    api_prefix: str = 'api'  #POST /api/<function>
    rpc_prefix: str = 'rpc'  #POST /rpc/<function>, the same routes as /api; empty turns it off
    login_max_failures: int = 10
    login_window: int = 300
    trusted_proxy_hops: int = 0  #0: the socket peer is the client
    admin_ui: bool = False  #serve /admin (administrators only)
    legacy_route: bool = True  #serve the {func: args} route for existing clients
    max_body_bytes: int = DEFAULT_MAX_BODY
    cookie_secure: bool = False
    strict_arguments: bool = False  #legacy route ignores unknown arguments, like the old server


def load_settings() -> Settings:
    env = os.environ.get
    return Settings(
        db_url=env('HYDRA_DB_URL') or None,
        host=env('HYDRA_SERVER_HOST') or _config('hydra_server', 'domain', '127.0.0.1'),
        port=int(env('HYDRA_SERVER_PORT') or _config('hydra_server', 'port', 8080)),
        json_path=(env('HYDRA_JSON_PATH') or _config('hydra_server', 'json_path', 'json')).strip('/'),
        api_prefix=(env('HYDRA_API_PREFIX') if env('HYDRA_API_PREFIX') is not None else _config('hydra_server', 'api_prefix', 'api')).strip('/'),
        rpc_prefix=(env('HYDRA_RPC_PREFIX') if env('HYDRA_RPC_PREFIX') is not None else _config('hydra_server', 'rpc_prefix', 'rpc')).strip('/'),
        login_max_failures=int(env('HYDRA_LOGIN_MAX_FAILURES') or 10),
        login_window=int(env('HYDRA_LOGIN_WINDOW') or 300),
        trusted_proxy_hops=int(env('HYDRA_TRUSTED_PROXY_HOPS') or 0),
        admin_ui=(env('HYDRA_ADMIN_UI') or _config('hydra_server', 'admin_ui', 'N')).upper() == 'Y',
        legacy_route=(env('HYDRA_LEGACY_ROUTE') or _config('hydra_server', 'legacy_route', 'Y')).upper() != 'N',
        max_body_bytes=int(env('HYDRA_MAX_BODY_BYTES') or DEFAULT_MAX_BODY),
        cookie_secure=(env('HYDRA_COOKIE_SECURE') or 'N').upper() == 'Y',
        strict_arguments=(env('HYDRA_STRICT_ARGUMENTS') or 'N').upper() == 'Y',
    )
