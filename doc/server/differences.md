# Differences from the old hydra-server

Where the new server deliberately behaves differently from the Spyne server.

## Endpoints that never worked, now fixed

* `search_datasets`: the old wrapper passed 16 positional arguments to a
  function taking 15 in a different order, so every call raised `TypeError`.
  It is now served with the hydra_base signature. The old names `name` and
  `metadata_name` are accepted. The old `dimension` and `unit` filters never
  worked and do not exist in hydra_base: a request that sends them is
  rejected with 400, not silently ignored.
  hydra_base also had three defects, fixed on master: hidden datasets were
  returned to every user, `inc_metadata='Y'` raised an error, and combining
  `scenario_id`, `attr_id` and `type_id` produced an ambiguous query.
* `delete_duplicate_resourceattributes`: now accepts an optional `network_id`
  to limit the clean-up to one network. With no argument it still runs over
  every network in the database.

## Endpoints not migrated

* Plugins, SOAP, JSONP and HTTP-RPC. The plugin code in hydra_base
  (`hydra_base.lib.plugins`: `get_plugins`, `run_plugin`, `check_plugin_status`,
  which started programs with `subprocess`), its `[plugin]` config section and
  its XSD files are removed. Nothing in HWI or the client used them.
* `add_attribute_no_checks`, `check_json`, `get_network_scenarios`,
  `get_rules`, `get_scenario_rules`: the old server called hydra_base
  functions that do not exist, so these always failed.
* `get_network_as_json`: returned `json.dumps(str(network))`, which is not
  usable JSON.

## Behaviour kept for compatibility

* Argument matching follows the old Spyne server: an argument object is
  matched to parameters by name and a list by position. Unknown names are
  ignored (and logged) on the legacy route; set `HYDRA_STRICT_ARGUMENTS=Y` to
  reject them with 400. The new `/api` and `/rpc` routes are always strict. The remote
  client only ever sent keyword arguments or its first positional argument
  as the whole argument object, so positional calls through it (e.g.
  `client.get_project(5)`) never worked against the old server and still do not.

* Defaults of the old server are applied on the legacy route when a client
  omits a parameter (`legacy_defaults`), including defaults that differ from
  hydra_base's own, e.g. `get_network` omits attributes and results but
  includes data, and `delete_resourcegroup` and the `purge_*` endpoints
  default `purge_data` to 'Y'.
* Parameters the old server accepted but ignored are still accepted and
  dropped (`legacy_ignored`), e.g. `add_rule(include_network_users)`.
* Where a wire parameter named `user_id` means a *target* user
  (`delete_user`, `update_user_password`, `get_user_roles`,
  `get_user_permissions`, `get_projects`) it is mapped to that function's
  target parameter; the caller's identity always comes from the session.

## Interim

* A failed login is committed (the old server rolled it back, so the lockout
  counter never advanced).
* A failed commit is reported to the client as an error. hydra_base's
  `commit_transaction()` logs it and carries on, so the old server could
  answer success for work that was not saved.

## Sessions

* Session ids are new random tokens, not Beaker ids; sessions made by the old
  server are not recognised after cutover (clients must log in again). A client
  that holds a stale id gets 401 and must log in.
* Sessions now expire (7 days idle and 7 days absolute by default, both configurable). Beaker's
  sessions never expired. Long-running jobs that hold one session beyond that
  must log in again.
* `get_session_user` returns `{'user_id', 'username'}` rather than the Beaker
  session object.
* The `beaker` dependency and the `beaker_cache` table are no longer used.
* HWI made Beaker sessions itself and passed the id to job apps. Those ids are
  not recognised; HWI uses `hydra_base.lib.service.create_session` instead
  (HWI commit `7cbf560cb`). Not on the wire.
* Changing a password, your own or someone else's, ends all of that user's
  sessions, the current one included; the user logs in again. (Previously a
  self-service change kept them.)

## Uploads (`add_image`, `add_file` and their `get_` and `remove_` pairs)

Neither HWI nor hydra-client-python calls these. The old code let a client name
any path: `name='../../x'`, an absolute name or `resource_type='..'` wrote
or deleted files anywhere the server could, with no ownership check and no size
limit. Now:

* `name` is one path component (letters, digits, `_`, `-`, `.`, space; at most
  100 characters; no leading dot). Anything else, or a path resolving outside
  the storage directory (symlinks included), is 400.
* Files attach only to a `network` or `project`; the user needs read access to
  get one and write access to add or remove one.
* Images (`png`, `jpg`, `jpeg`, `gif`, `webp`) can be added and removed by
  administrators only; any logged-in user can read them.
* A file is created exclusively and is never overwritten; a failed write
  removes the partial file.
* Size limit `[filesys] max_bytes` (default 20 MB) as well as the request body
  limit.
* Data is base64 text both ways, as a Spyne ByteArray was in JSON. `get_image`
  and `get_file` used to return the bytes decoded as text, which corrupted
  binary files.

## Login hardening

* A client address that fails `HYDRA_LOGIN_MAX_FAILURES` (10) logins within
  `HYDRA_LOGIN_WINDOW` (300 s) gets HTTP 429 (`Client.TooManyRequests`, with
  `Retry-After`) on every login route, including correct credentials, until the
  oldest failure ages out. Successes do not reset the count. The old server had
  only the per-account lockout. Existing clients treat 429 as any other error.
* Behind a reverse proxy set `HYDRA_TRUSTED_PROXY_HOPS` to the number of
  proxies, or all clients share the proxy's address and its limit.
* Unknown users, locked accounts and wrong passwords return the same 401 body
  and cost the same time, so usernames cannot be enumerated.
* A non-string password or an over-long username is 401, not 500.
* An account with `password_login_disabled` set (second-factor-only accounts,
  set by HWI) cannot log in with a password on any route (`/json`,
  `/api/login`, `/rpc/login`, `/admin/login`). The answer is the same 401 as a
  wrong password.
* Failed logins are logged (reason, username, client address; never the
  password). Passwords are never logged at any level; a test enforces it.
* The per-account lockout is unchanged, and still lets anyone lock a known
  account; administrators can unlock it in /admin.
* Start-up logs warnings for: no Secure cookie, admin UI without one, and a
  database connection using the MySQL root account.

## Permission checks now deny

`check_perm` and `check_role` (and so `@required_perms` / `@required_role`)
never denied anything: they waited for `NoResultFound` from a query that
returns an empty list. Every authenticated user could therefore call every
function that relies on them, such as `delete_user`, `add_role`,
`set_user_role` and another user's `update_user_password`. They now raise
`PermissionError` (HTTP 403 `Client.AuthorizationError`), and a missing user id
is denied.

What was done so ordinary users keep working:

* The `developer` role (held by almost every user) gains `get_network`,
  `get_template`, `get_rules`, `add_rules`, `update_rules`, `delete_rules` and
  `get_user` (read-only user lookup, which HWI needs to share), and loses
  `add_template`, `edit_template` and `delete_template`: developers do not
  modify templates or manage users. Both in the seeded defaults and in alembic
  `d8f2b6a41c93` (idempotent).
* A user can always change their own password and display name; `edit_user` is
  only needed for someone else's (`required_perms_unless_self`).
* `whoami` needs no permission.
* The login path no longer depends on the user holding any permission.
* `[permissions] mode = audit` logs `WOULD DENY` and allows, so enforcement can
  be rolled out by watching what real users need before turning it on.
  Default is `enforce`.
* `hydra-api-server permissions` reports, per role, the functions it would
  refuse and how many users hold the role. Read-only.

Also checked now:

* Notes (`get_note`, `get_notes`, `add_resource_note`, `update_note`,
  `purge_note`) follow the resource they are attached to: reading needs read
  access to the network, scenario, node, link, group or project, and
  adding, changing, moving or removing needs write access. `get_notes` answers
  `[]` for a resource the user cannot read.
* `add_child_template` needs `add_template`; `add_child_templatetype` and
  `add_child_typeattr` need `edit_template`.
* The `created_by` / `updated_by` columns take the acting user from a
  per-thread value. Earlier it was an attribute on the shared session object,
  so concurrent requests could record each other's user.

Not changed: 183 functions have no permission check at all and rely on
per-object ownership checks inside them. Those checks were not audited here.

## Result shapes (golden corpus)

The original server serialised every result through the endpoint's Spyne return type: only
the declared fields, coerced to the declared types, with defaults filled in and empty
optional fields left out. That is slow and is not reproduced. Every endpoint returns the
full object hydra_base produces, so replies carry more fields than before (and null where
the original omitted a field). Clients that read named fields are unaffected. Checked by
`tests/server/test_golden_replay.py` against `tests/golden/corpus/legacy-spyne.json`, which
allows extra fields but nothing missing or changed unless listed.

Fields the original filled in that hydra_base does not have are deliberately not added:
unit `abbr` and `info` (hydra_base calls them `abbreviation` and `description`; clients
update if they need them), and the empty `types` / `attributes` / `appdata` lists and
`description: ""` that Spyne wrote on new objects (blank data is wasted transfer). All are
listed in `ACCEPTED`.

A dataset's `value` is the stored text everywhere (`get_dataset`, scenarios, templates), not the
number `JSONObject` turned a digit-only string into (`'007'` was `7`, `'-15'` was `-15.0`);
`metadata` is a dict of strings, where the original sent a JSON string.

Fields the original derived are still present, because clients read them: a resource attribute's
`name` and `ref_id`; a resource's `types[]` with the template type's `id`, `name`, `type_name`,
`template_id` and `template_name` (`id` is what a client sends back when it assigns types); a type
attribute's `is_var`. `update_node`, `update_link` and `update_group` return the resource with its
attributes and types. `update_rule` no longer fails when `format` or `status` is left out, and a
project rule is no longer written to `network_id`.

### Replay against real data (#337)

`tools/replay` runs the original server and this one side by side on the same copy of the live data
and compares read-only calls (`compare.py`). On a copy with 197,000 networks, 1,265 calls over 75
sampled networks, templates, users and datasets: no unexplained differences, and this server took
26 s against the original's 142 s. The differences it accepts are listed in `compare.py`. Notably
the original's `get_template_attributes` joined `Attr.id` to `TypeAttr.id` and returned the wrong
attributes.

**Caches.** Templates and project lists are cached (`hydra_base/lib/cache.py`) in diskcache under
the system temp directory, or in memcached. The cache holds whole result objects, so servers of
different versions must not share one: a new server would serve an old server's shape, and the
reverse. Give the new server its own cache (its own `TMPDIR`, or its own memcached) or flush it at
cutover. A replay that shared the cache showed differences that were not real.

About 67 endpoints answered the text `'OK'` whatever the library returned (`delete_*`,
`share_*`, `set_*_status` ...); the legacy route still does (`hydra_base/api/legacy_ok.py`,
generated from the original source). `/api` returns the function's own result.

Deliberate differences, all listed with reasons in `ACCEPTED` in that test:

* `add_user` no longer returns the password hash (the original did). `password` is never
  emitted by any legacy endpoint.
* Authentication failures are a uniform 401 `Client.AuthenticationError`. The original
  answered 500, and named the failure (unknown user / wrong password) in the message.
* Not found, bad arguments and no session have proper HTTP statuses (404, 400, 401)
  instead of 500. The fault codes and texts are the original ones (`HydraError 300`).
  Unknown functions are 404 `Client.ResourceNotFound`, as before.
* `get_user_by_name` returns the user (without password); the original returned `{}`.
* `/api` and `/rpc` remove the stored password hash from every result, as the
  legacy route does.
* `login` and `get_remote_session` return exactly `{"user_id": n}`.
* Endpoints the original declared as opaque dicts (`get_network`, `get_project`, ...) return
  whatever hydra_base now returns, which has some additional fields (`alt_x`, `alt_y`,
  `owners[].is_admin`, `networks`, `layout`).
* `get_networks` honours `include_attributes` (default 'N' on the legacy route, as in the
  original). hydra_base's own default stays True.
