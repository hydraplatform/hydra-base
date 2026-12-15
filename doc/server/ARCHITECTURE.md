# hydra_base.server: architecture

Replaces hydra-server (Spyne). Tracking issue: #338.

## Goals

1. Same wire interface, so hydra-client-python works unchanged. HWI needs one
   change: it made Beaker sessions itself (see `running.md`).
2. The API is defined once, in hydra_base. Adding or changing a parameter in
   a `hydra_base.lib` function needs no change anywhere else.
3. Secure by default: nothing is exposed unless marked, and the caller's
   identity only ever comes from the authenticated session.
4. Modern, maintained stack (ASGI) with a published schema.

## Layout

```
hydra_base/
  lib/            business logic (unchanged); functions marked with @expose
  api/            transport-independent API definition (no web dependencies)
    registry.py     @expose, Registry, signature capture
    adapter.py      wire payload <-> function call (Y/N, JSONObject, dates, Decimal)
    manifest.py     generate / diff api-manifest.json (breaking-change check)
    errors.py       exceptions -> {faultcode, faultstring} + HTTP status
  server/         HTTP transport, optional extra: pip install hydra-base[server]
    app.py          ASGI app factory
    legacy.py       POST /json   {func: args}  (existing clients; implemented)
    routes.py       POST /api/{func}  + /api/openapi.json (new; prefix configurable, may be empty)
    auth.py         login, opaque session tokens, get_remote_session (HWI)
    transaction.py  per-request commit / rollback / close
    config.py       settings
    cli.py          hydra-api-server run | manifest
tests/api/        registry, manifest, errors (no database needed)
tests/server/     route tests, golden-corpus replay
doc/server/       this document, inventory.md
```

`hydra_base.api` has no dependency on a web framework, so `JSONConnection`
(local, in hydra-client-python) can use the same adapter as the server and
local and remote calls behave identically.

## Request flow

```
client --POST /json {"get_project": {"project_id": 3}}--> legacy route
  auth.current_user(request)        -> user_id (session cookie or Bearer; a Bearer that is
                                       not a session is checked with the OAuth provider)
  registry.get("get_project")       -> ExposedFunction or 404
  adapter.bind_arguments(...)       -> validates names against the signature,
                                       translates legacy_params, coerces types,
                                       sets user_id from the session
  with request_transaction():       -> commit / rollback / close
      result = entry.func(...)      (permission checks inside hydra_base.lib)
  adapter.prepare_result(result)    -> JSON
errors.to_fault(exc)                -> {"faultcode", "faultstring"} + status
```

## `@expose`

```python
@expose
@required_perms('get_project')
def get_project(project_id, include_deleted_networks=False, **kwargs): ...
```

* Does not wrap the function; direct calls are unchanged.
* Applied outermost. The signature is read through `__wrapped__`.
* Excludes `**kwargs` and `user_id` from the client-settable parameters.
* Options: `name`, `auth`, `aliases` (old names), `legacy_params` (old
  parameter names), `deprecated`.
* An authenticated function must accept `user_id`, enforced at import time.
* Unknown arguments from a client are rejected, never forwarded.

## Staying in sync

The manifest (`api-manifest.json`) is generated from the registry and
committed. CI regenerates and compares it: removed or renamed functions and
parameters, changed defaults and new required parameters fail unless declared
with `aliases` / `legacy_params`. Additions are fine.

## Migration

`inventory.md` lists every current hydra-server endpoint against hydra_base:

* endpoints identical in name and parameters: just add `@expose`;
* endpoints with differing parameters: reconcile, hydra_base is canonical,
  use `legacy_params` for old names;
* endpoints with no hydra_base function: implement in hydra_base (preferably
  parameterised) with the old name kept as an alias.

Plugins are removed. SOAP, JSONP and HTTP-RPC are not migrated. Running and cutting over: `running.md`.

## Admin UI

`/admin` (off unless `HYDRA_ADMIN_UI=Y`): dashboard (version, uptime, traffic,
legacy share, recent errors, settings), API function table (options, legacy
behaviour, per-function call and error counts for legacy and `/api`), live
sessions (end one), users (failed logins, unlock, end a user's sessions).
Server-rendered, no JavaScript or third-party assets; administrators only;
CSRF token on every change; strict CSP; changes are logged. Counters are
per process and reset on restart (`server/metrics.py`).

## Sessions

Implemented in `hydra_base.lib.service` (so HWI and the server share them):
opaque random tokens (256 bits), only the SHA-256 hash stored in `tUserSession`
(model `UserSession`, alembic `c3a91d5e7f20`). Nothing is pickled and there is
no signing key. Rows are written through the normal `DBSession`, so they commit
with the request transaction.

* ends on logout (row deleted), after `[COOKIES] SESSION_IDLE_HOURS` without use
  (default 168) or `SESSION_MAX_HOURS` since login (default 168, i.e. 7 days); 0 disables a limit
* `last_seen` is refreshed at most every 5 minutes; expired rows are purged at login
* a session whose user no longer exists is dead
* `revoke_user_sessions(user_id, except_session_id=None)` ends a user's sessions;
  called when an administrator resets another user's password and when a user is deleted
  (also on a self-service password change, the current session included)
* the `beaker.session.id` cookie name is kept; `Authorization: Bearer <token>`
  is also accepted on `/api`
* an OAuth bearer token (`server/bearer.py`): a request whose `Authorization: Bearer` value
  is not a live session is authenticated by asking the OAuth provider whether the token is
  active (RFC 7662 introspection), then matching its username to a Hydra user. The session is
  always looked up first. Off unless `[oauth] introspection_url` is set. The legacy route
  takes sessions from the cookie only, so a bearer value there is only ever a token. It
  creates no session and does not open `/admin`. This is how accounts with
  `password_login_disabled` (second factor required, flag set by HWI) authenticate: their
  password login is refused. See `running.md`.
* `get_remote_session` (HWI): presenting a live session id adopts it as the
  cookie. The trust model is the same as the cookie's: possession of the
  unguessable, expiring token is the proof. It cannot create or extend a session.
* existing Beaker sessions are not migrated; users log in again at cutover

## Open points

* Starlette vs FastAPI (Starlette is enough for routes generated from the
  registry; FastAPI adds OpenAPI helpers).
* Decimal/date serialisation details, to be fixed by the golden corpus.
