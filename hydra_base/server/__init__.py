"""
hydra_base.server: HTTP transport for the Hydra API (optional; install with
``pip install hydra-base[server]``).

Modules:
    app          builds the ASGI application and mounts the routes
    legacy       POST /json  - the original {func: args} envelope, for existing clients
    rpc          POST /rpc/{func} - new route, schema published as OpenAPI
    auth         sessions/tokens, login, get_remote_session (HWI)
    transaction  per-request DB transaction and session cleanup
    config       server settings (env / hydra.ini)
    cli          ``hydra-api-server`` console entry point

Nothing here defines API functions: routes are generated from the
``hydra_base.api`` registry.
"""
