# hydra_base.server: architecture

Replaces hydra-server (Spyne). Tracking issue: #338.

## Goals

1. Same wire interface, so hydra-client-python and HWI work unchanged.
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
  auth.current_user(request)        -> user_id (session cookie or Bearer)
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

Plugins are not migrated. SOAP, JSONP and HTTP-RPC are not migrated.

## Sessions

Opaque random tokens, stored hashed in a database table with expiry and
revocation. The `beaker.session.id` cookie name is kept for compatibility;
`Authorization: Bearer` is also accepted. `get_remote_session` is required
for HWI and is carried over; its trust mechanism is to be defined before the
session store is replaced.

## Open points

* HWI's exact use of `get_remote_session` and cookies.
* Starlette vs FastAPI (Starlette is enough for routes generated from the
  registry; FastAPI adds OpenAPI helpers).
* Decimal/date serialisation details, to be fixed by the golden corpus.
