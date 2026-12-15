# Running hydra_base.server

`hydra_base.server` replaces the Spyne based `hydra-server`. It speaks the same
wire protocol on `POST /json` (`{"function": {args}}`, the `beaker.session.id`
cookie, `Y`/`N` booleans, `{faultcode, faultstring}` errors), so
hydra-client-python needs no change. HWI needs one change, which must be
released before or with the new server (see "Moving from hydra-server").
It also serves `POST /api/<function>` and the same routes under `/rpc` with
proper HTTP statuses, strict arguments and an OpenAPI document at
`/api/openapi.json`. See `differences.md` for every deliberate difference and
`ARCHITECTURE.md` for the design.

## Install

    pip install "hydra-base[server]"

`[server]` adds Starlette and uvicorn; the library alone does not need them.
Python 3.8 or later.

## Run

    hydra-api-server run --host 127.0.0.1 --port 8080 [--workers N]

Other commands:

    hydra-api-server manifest --check    #the API manifest matches the code
    hydra-api-server permissions         #who would be refused what (read-only)

`GET /health` answers with the number of functions served.

## Settings

Environment variables win over the `[hydra_server]` section of `hydra.ini`.
The database URL comes from `HYDRA_DB_URL` or `[mysqld] url`.

| Variable | Default | |
|---|---|---|
| `HYDRA_DB_URL` | `[mysqld] url` | database |
| `HYDRA_SERVER_HOST`, `HYDRA_SERVER_PORT` | `127.0.0.1`, `8080` | bind address |
| `HYDRA_JSON_PATH` | `json` | path of the legacy route |
| `HYDRA_API_PREFIX` | `api` | path prefix of the `/api/<function>` routes |
| `HYDRA_LEGACY_ROUTE` | `Y` | `N` turns the `{func: args}` route off |
| `HYDRA_STRICT_ARGUMENTS` | `N` | `Y` rejects, not ignores, unknown arguments on the legacy route |
| `HYDRA_LOGIN_MAX_FAILURES`, `HYDRA_LOGIN_WINDOW` | `10`, `300` | failed logins per client address per window before 429 (`0` = off) |
| `HYDRA_TRUSTED_PROXY_HOPS` | `0` | proxies whose `X-Forwarded-For` is trusted |
| `HYDRA_COOKIE_SECURE` | `N` | `Y` marks the session cookie Secure: set it behind TLS |
| `HYDRA_MAX_BODY_BYTES` | 200 MB | request body limit |
| `HYDRA_ADMIN_UI` | `N` | `Y` serves `/admin` (administrators only) |

Bearer tokens from an OAuth provider (HWI) are configured in the `[oauth]` section of
`hydra.ini` only, and are off while `introspection_url` is unset:

| `[oauth]` option | Default | |
|---|---|---|
| `introspection_url` | none | the provider's RFC 7662 endpoint, e.g. `https://<hwi host>/oauth/introspect` |
| `client_id`, `client_secret` | none | credentials this server presents to it (HTTP Basic); the client needs the `introspect` scope |
| `username_field` | `username` | member of the answer that holds the Hydra username |
| `required_scope` | none | scope the token must carry |
| `cache_seconds` | `30` | how long an `active` answer is trusted (capped by the token's `exp`) |
| `timeout` | `5` | seconds to wait for the provider |

A request whose `Authorization: Bearer` value is not a live session is checked with the
provider; any failure (provider unreachable, inactive token, user not in Hydra) is the same
401 as a missing session. Users flagged `password_login_disabled` (second factor enrolled or
required in HWI) cannot log in with a password and must use a token
(`hydra-client-python`: `bearer_token=`).

Other `hydra.ini` settings that matter: `[COOKIES] SESSION_IDLE_HOURS` and
`SESSION_MAX_HOURS` (default 168 each), `[security] max_login_attempts`,
`[filesys] img_src`, `file_src`, `max_bytes`, `[permissions] mode`
(`enforce` or `audit`) and `[cache] type`.

## Deploy

* Put a TLS terminating reverse proxy in front, set `HYDRA_COOKIE_SECURE=Y` and
  `HYDRA_TRUSTED_PROXY_HOPS` to the number of proxies, so the login limiter sees
  real client addresses.
* The server runs under uvicorn. Use `--workers` for more than one process;
  the login limiter and the admin counters are per process.
* Do not expose `/admin` publicly.

## Moving from hydra-server

1. **Back up the database.** Apply the migrations to a copy first:
   `alembic upgrade head` (see `README.md`). This adds `tUserSession`, the
   developer role changes (`d8f2b6a41c93`) and the other revisions on this
   branch.
2. **Run `hydra-api-server permissions`** against that database. It lists, per
   role, the functions the role would be refused and how many users hold it,
   plus users with no role. Permissions are now enforced, where the old
   `check_perm` allowed everything.
3. **Optionally start with `[permissions] mode = audit`**: the server logs
   `WOULD DENY` and allows. Watch the log while real users work, fix the role
   grants, then set `enforce` (the default).
4. **Isolate the cache.** Templates and project lists are cached as whole
   objects, in diskcache (the system temporary directory) or memcached. The
   new server must not share a cache with the old one, or it will serve the old
   server's object shapes. Use a separate `TMPDIR` or memcached instance, or
   flush the cache at cutover.
5. **Release the matching HWI change first.** HWI creates its own Hydra
   session after the second factor and passes the id to job apps, which call
   this server. The old code made Beaker sessions, which the new server does
   not recognise, so every job run fails with 401. HWI commit `7cbf560cb`
   (`hydra_connector.create_session` uses `hydra_base.lib.service.create_session`
   when present, and the browser gets a new session after a password change) works
   with both servers, so it can be released ahead of the cutover. HWI must also
   run a hydra-base that has `create_session` (this branch).
6. **Configure bearer tokens, if HWI two-factor is in use.** Register an OAuth client in HWI
   with scope `introspect`, put its id and secret and `introspection_url` in `[oauth]`, and only
   then run `flask twofa-sync-flags` in HWI. Flagged users are refused a password login, so
   syncing flags before this leaves their scripts with no way to authenticate. Check a flagged
   user's token against `POST /json` and `/api`, and that their password login is refused.
7. **Decide the login limit.** HWI makes every user's login from one address,
   and the server limits failed logins per client address (10 in 300 s by
   default, `HYDRA_LOGIN_MAX_FAILURES` and `HYDRA_LOGIN_WINDOW`). A few typos
   across all HWI users would lock everyone out with 429. Raise the limit
   substantially for the HWI host or run HWI behind a proxy and set
   `HYDRA_TRUSTED_PROXY_HOPS`; the value for production is a deployment decision.
8. **Cut over.** Sessions made by the old server are not recognised: users log
   in again. Stop hydra-server, start
   `hydra-api-server run` on the same address, and point nothing else.
9. **Check** `GET /health`, a login from HWI, a job run from HWI, and the log
   for 4xx and 5xx.

Rolling back is stopping the new server and starting the old one. The new
`tUserSession` table and the revoked developer template permissions stay; the
old server ignores the table.

## Tests

    pip install -e ".[server,test]"
    pytest --db-backend sqlite --no-externaldb

`tests/server` covers the routes, sessions, permissions, uploads and a replay of
a corpus recorded from the original server (`tests/golden`).
`tests/test_remote_client.py` drives the unchanged hydra-client-python over HTTP.
`tools/replay` compares the old and new servers on a copy of real data.
