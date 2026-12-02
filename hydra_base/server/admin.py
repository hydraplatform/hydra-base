"""
Admin pages (off unless ``HYDRA_ADMIN_UI=Y``).

    GET  /admin                dashboard: status, settings, traffic, recent errors
    GET  /admin/api            every API function: options, legacy behaviour, call counts
    GET  /admin/sessions       live sessions; end one, or all of a user's
    GET  /admin/users          users: failed logins, unlock, end sessions
    GET/POST /admin/login      administrators only
    POST /admin/logout

Server-rendered HTML with no JavaScript and no third-party assets. Every page
requires a valid session belonging to an administrator; every change is a POST
carrying a CSRF token derived from the session id; output is escaped; the CSP
forbids scripts and framing. Changes are written to the log.
"""
import datetime
import hashlib
import hmac
import html
import logging
import time
from urllib.parse import parse_qs

from starlette.concurrency import run_in_threadpool
from starlette.responses import RedirectResponse, Response
from starlette.routing import Route

from .. import db
from ..api.errors import AuthenticationFailed, TooManyRequests
from . import auth, metrics
from .legacy import _set_session_cookie
from .ratelimit import client_address
from .transaction import request_transaction

log = logging.getLogger(__name__)

CSP = ("default-src 'none'; style-src 'self'; form-action 'self'; "
       "frame-ancestors 'none'; base-uri 'none'")

CSS = """
:root{--bg:#fff;--fg:#1d2330;--mut:#5b6475;--line:#d9dde5;--card:#f6f7f9;--acc:#1f5fbf;--bad:#b3261e;--ok:#1b7a3c}
@media (prefers-color-scheme:dark){:root{--bg:#14171d;--fg:#e6e9ef;--mut:#9aa3b2;--line:#2c313c;--card:#1b1f27;--acc:#6ea2ff;--bad:#ff8a80;--ok:#6fd08c}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.45 system-ui,sans-serif}
header{border-bottom:1px solid var(--line);padding:.6rem 1rem;display:flex;gap:1rem;flex-wrap:wrap;align-items:center}
header b{margin-right:.5rem}nav{display:flex;gap:.9rem;flex:1}nav a{color:var(--mut);text-decoration:none}nav a.on{color:var(--fg);font-weight:600}
main{padding:1rem;max-width:1200px;margin:0 auto}h1{font-size:1.25rem;margin:.2rem 0 1rem}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:.7rem;margin-bottom:1.2rem}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:.7rem .9rem}.card span{display:block;color:var(--mut);font-size:.8rem}.card strong{font-size:1.4rem}
table{border-collapse:collapse;width:100%;margin:.4rem 0 1.4rem}th,td{text-align:left;padding:.35rem .6rem;border-bottom:1px solid var(--line);vertical-align:top}
th{color:var(--mut);font-weight:600;font-size:.8rem;text-transform:uppercase;letter-spacing:.03em}td.n,th.n{text-align:right;font-variant-numeric:tabular-nums}
.wrap{overflow-x:auto}.mut{color:var(--mut)}.bad{color:var(--bad)}.ok{color:var(--ok)}code{font-size:.85em}
.tag{display:inline-block;border:1px solid var(--line);border-radius:4px;padding:0 .35rem;font-size:.75rem;margin:0 .15rem .15rem 0;color:var(--mut)}
button,input[type=text],input[type=password]{font:inherit;padding:.3rem .6rem;border-radius:6px;border:1px solid var(--line);background:var(--bg);color:var(--fg)}
button{cursor:pointer}button.danger{color:var(--bad);border-color:var(--bad)}form.inline{display:inline}
.msg{padding:.5rem .8rem;border-radius:6px;background:var(--card);border:1px solid var(--line);margin-bottom:1rem}
form.login{max-width:320px;margin:4rem auto;display:grid;gap:.7rem}
@media (max-width:640px){main{padding:.7rem}}
"""


def esc(value):
    return html.escape('' if value is None else str(value), quote=True)


def csrf_token(session_id):
    return hmac.new(b'hydra-admin-csrf', session_id.encode('utf-8'), hashlib.sha256).hexdigest()


def ago(when):
    if when is None:
        return '-'
    seconds = max(0, int((datetime.datetime.utcnow() - when).total_seconds()))
    return duration(seconds) + ' ago'


def duration(seconds):
    for unit, size in (('d', 86400), ('h', 3600), ('m', 60)):
        if seconds >= size:
            return '%d%s' % (seconds // size, unit)
    return '%ds' % seconds


def until(when):
    if when is None:
        return 'never'
    seconds = int((when - datetime.datetime.utcnow()).total_seconds())
    return 'in ' + duration(seconds) if seconds > 0 else 'expired'


def page(title, active, body, session_id=None, message=None):
    nav = ''.join('<a href="/admin%s"%s>%s</a>' % (path, ' class="on"' if path == active else '', label)
                  for path, label in (('', 'Dashboard'), ('/api', 'API'), ('/sessions', 'Sessions'), ('/users', 'Users')))
    logout = ''
    if session_id:
        logout = ('<form method="post" action="/admin/logout"><input type="hidden" name="csrf" value="%s">'
                  '<button>Log out</button></form>' % csrf_token(session_id))
    note = '<div class="msg">%s</div>' % esc(message) if message else ''
    return ('<!doctype html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>%s - Hydra admin</title><link rel="stylesheet" href="/admin/style.css"></head><body>'
            '<header><b>Hydra admin</b><nav>%s</nav>%s</header><main><h1>%s</h1>%s%s</main></body></html>'
            % (esc(title), nav, logout, esc(title), note, body))


def respond(content, status=200):
    return Response(content, status_code=status, media_type='text/html',
                    headers={'Content-Security-Policy': CSP, 'X-Content-Type-Options': 'nosniff',
                             'Referrer-Policy': 'no-referrer', 'Cache-Control': 'no-store'})


def table(headers, rows, numeric=()):
    head = ''.join('<th%s>%s</th>' % (' class="n"' if i in numeric else '', h) for i, h in enumerate(headers))
    body = ''.join('<tr>%s</tr>' % ''.join('<td%s>%s</td>' % (' class="n"' if i in numeric else '', c)
                                           for i, c in enumerate(r)) for r in rows)
    return '<div class="wrap"><table><tr>%s</tr>%s</table></div>' % (head, body or
            '<tr><td colspan="%d" class="mut">Nothing to show</td></tr>' % len(headers))


def post_button(action, fields, label, csrf, danger=False):
    hidden = ''.join('<input type="hidden" name="%s" value="%s">' % (esc(k), esc(v)) for k, v in fields.items())
    return ('<form class="inline" method="post" action="%s"><input type="hidden" name="csrf" value="%s">%s'
            '<button%s>%s</button></form>' % (action, csrf, hidden, ' class="danger"' if danger else '', esc(label)))


# ---- data (each runs in a worker thread inside request_transaction) ----------

def _admin_for(session_id):
    """Return ``(user_id, username)`` if the session belongs to an administrator, else None."""
    from ..db.model import User
    found = auth.user_for_session(session_id)
    if found is None:
        return None
    user = db.DBSession.query(User).filter(User.id == found[0]).first()
    if user is None or not user.is_admin():
        return None
    return found


def _sessions():
    from ..db.model import User, UserSession
    rows = db.DBSession.query(UserSession, User.username).join(User, User.id == UserSession.user_id)\
        .order_by(UserSession.last_seen.desc()).all()
    return [(s.token_hash, s.user_id, name, s.cr_date, s.last_seen, s.expires_at) for s, name in rows]


def _users():
    from ..db.model import User, UserSession
    from sqlalchemy import func
    counts = dict(db.DBSession.query(UserSession.user_id, func.count()).group_by(UserSession.user_id).all())
    users = db.DBSession.query(User).order_by(User.username).all()
    return [(u.id, u.username, u.display_name, u.is_admin(), u.failed_logins or 0, u.last_login,
             counts.get(u.id, 0)) for u in users]


def _max_attempts():
    from ..lib.users import _max_login_attempts
    try:
        return int(_max_login_attempts())
    except Exception:
        return None


# ---- handlers ----------------------------------------------------------------

def build_routes(registry, settings):
    async def read_form(request):
        raw = await request.body()
        if len(raw) > 16 * 1024:
            return {}
        return {k: v[0] for k, v in parse_qs(raw.decode('utf-8', 'replace'), keep_blank_values=True).items()}

    def guard(handler, post=False):
        """Wrap a handler: require an administrator (and a CSRF token on POST)."""
        async def endpoint(request):
            session_id = request.cookies.get(auth.COOKIE_NAME)
            form = await read_form(request) if post else {}

            def check():
                with request_transaction():
                    return _admin_for(session_id)
            admin = await run_in_threadpool(check)
            if admin is None:
                return RedirectResponse('/admin/login', status_code=303)
            if post and not hmac.compare_digest(form.get('csrf', ''), csrf_token(session_id)):
                return respond(page('Refused', '', '<p>The form token is missing or wrong. '
                                    'Reload the page and try again.</p>', session_id), 403)
            return await run_in_threadpool(handler, request, session_id, admin, form)
        return endpoint

    def dashboard(request, session_id, admin, form, message=None):
        snap = metrics.snapshot()
        total = sum(v[0] for v in snap['calls'].values())
        errors = sum(v[1] + v[2] for v in snap['calls'].values())
        legacy = sum(v[0] for k, v in snap['calls'].items() if k[0] == 'legacy')
        with request_transaction():
            sessions, users = len(_sessions()), len(_users())
        from .. import __version__
        cards = [('Version', esc(__version__)), ('Functions', len(registry)), ('Live sessions', sessions),
                 ('Users', users), ('Uptime', duration(int(time.time() - snap['started']))),
                 ('Requests', total), ('Errors', errors),
                 ('Legacy share', '%d%%' % (100 * legacy // total) if total else '-')]
        body = '<div class="cards">%s</div>' % ''.join(
            '<div class="card"><span>%s</span><strong>%s</strong></div>' % (k, v) for k, v in cards)
        body += '<h2>Settings</h2>' + table(['Setting', 'Value'], [
            ('Legacy route', '<code>/%s</code>' % esc(settings.json_path) if settings.legacy_route else 'disabled'),
            ('API routes', '<code>%s/&lt;function&gt;</code>' % esc('/' + settings.api_prefix if settings.api_prefix else '')),
            ('Legacy unknown arguments', 'rejected' if settings.strict_arguments else 'ignored with a warning'),
            ('Secure cookie', 'yes' if settings.cookie_secure else 'no'),
            ('Max request body', '%d MB' % (settings.max_body_bytes // (1024 * 1024))),
            ('Session limits', 'see <code>[COOKIES] SESSION_IDLE_HOURS / SESSION_MAX_HOURS</code>')])
        body += '<h2>Recent errors <span class="mut">(this process)</span></h2>' + table(
            ['When', 'Route', 'Function', 'Status'],
            [(time.strftime('%H:%M:%S', time.localtime(t)), esc(r), esc(n), esc(s)) for t, r, n, s in snap['recent'][:15]])
        return respond(page('Dashboard', '', body, session_id, message))

    def api_page(request, session_id, admin, form):
        snap = metrics.snapshot()
        calls = snap['calls']
        rows = []
        for e in sorted(registry.entries(), key=lambda e: e.name):
            api, legacy = calls.get(('api', e.name)), calls.get(('legacy', e.name))
            tags = ''.join('<span class="tag">%s</span>' % esc(t) for t in (
                [e.module.split('.')[-1]] + (['no auth'] if not e.auth else []) +
                (['deprecated'] if e.deprecated else []) +
                ['alias: ' + a for a in e.aliases] +
                ['legacy name: %s=%s' % kv for kv in e.legacy_params.items()] +
                ['legacy default: %s' % k for k in e.legacy_defaults] +
                ['unsupported: ' + u for u in e.unsupported]))
            rows.append(('<code>%s</code>' % esc(e.name),
                         ', '.join(('<b>%s</b>' if p.required else '%s') % esc(p.name) for p in e.params) or '-',
                         tags, legacy[0] if legacy else 0, api[0] if api else 0,
                         sum(c[1] + c[2] for c in (legacy, api) if c)))
        body = '<p class="mut">Calls and errors are counted by this process since it started. ' \
               'Required parameters are in bold.</p>' + \
               table(['Function', 'Parameters', 'Notes', 'Legacy calls', 'API calls', 'Errors'], rows, numeric=(3, 4, 5))
        return respond(page('API functions (%d)' % len(registry), '/api', body, session_id))

    def sessions_page(request, session_id, admin, form, message=None):
        with request_transaction():
            rows = _sessions()
        csrf = csrf_token(session_id)
        mine = hashlib.sha256(session_id.encode('utf-8')).hexdigest()
        body = table(['User', 'Session', 'Started', 'Last used', 'Expires', ''], [
            (esc(name), '<code>%s</code>%s' % (esc(h[:10]), ' (this one)' if h == mine else ''), ago(cr), ago(seen),
             until(exp), post_button('/admin/sessions/end', {'id': h}, 'End', csrf, danger=True))
            for h, uid, name, cr, seen, exp in rows])
        return respond(page('Sessions (%d)' % len(rows), '/sessions', body, session_id, message))

    def users_page(request, session_id, admin, form, message=None):
        with request_transaction():
            rows = _users()
            limit = _max_attempts()
        csrf = csrf_token(session_id)
        out = []
        for uid, name, display, is_admin, failed, last_login, nsess in rows:
            locked = limit is not None and failed >= limit
            state = '<span class="bad">locked</span>' if locked else ('<span class="mut">%d failed</span>' % failed if failed else '<span class="ok">ok</span>')
            actions = ''
            if failed:
                actions += post_button('/admin/users/unlock', {'user_id': uid}, 'Unlock', csrf)
            if nsess:
                actions += post_button('/admin/users/endsessions', {'user_id': uid}, 'End sessions', csrf, danger=True)
            out.append((esc(name), esc(display), 'admin' if is_admin else '', state,
                        esc(last_login.strftime('%Y-%m-%d %H:%M') if last_login else '-'), nsess, actions))
        body = '<p class="mut">Lockout after %s failed logins.</p>' % esc(limit if limit is not None else '?') + \
               table(['User', 'Name', '', 'Login state', 'Last login', 'Sessions', ''], out, numeric=(5,))
        return respond(page('Users (%d)' % len(rows), '/users', body, session_id, message))

    def act(handler, description):
        def run(request, session_id, admin, form):
            try:
                with request_transaction():
                    message = handler(form, admin[0])
            except Exception as exc:
                log.warning("Admin action %s failed: %s", description, exc)
                message = 'That did not work: %s' % exc
            else:
                log.warning("ADMIN %s (by %s): %s", description, admin[1], dict((k, v) for k, v in form.items() if k != 'csrf'))
            return message
        return run

    def end_session(form, admin_id):
        from ..db.model import UserSession
        n = db.DBSession.query(UserSession).filter(UserSession.token_hash == form.get('id', '')).delete()
        return 'Ended %d session.' % n

    def unlock(form, admin_id):
        from ..db.model import User
        from ..lib.users import reset_failed_logins
        user = db.DBSession.query(User).filter(User.id == int(form.get('user_id', 0))).one()
        reset_failed_logins(user.username, flush=True, user_id=admin_id)
        return 'Unlocked %s.' % user.username

    def end_sessions(form, admin_id):
        from ..lib.service import revoke_user_sessions
        return 'Ended %d session(s).' % revoke_user_sessions(int(form.get('user_id', 0)))

    def action_endpoint(handler, description, show):
        run = act(handler, description)
        def endpoint(request, session_id, admin, form):
            return show(request, session_id, admin, form, run(request, session_id, admin, form))
        return endpoint

    async def style(request):
        return Response(CSS, media_type='text/css', headers={'Cache-Control': 'max-age=3600'})

    async def login_form(request):
        error = ''
        if request.method == 'POST':
            form = await read_form(request)
            client = client_address(request, settings.trusted_proxy_hops)

            def attempt():
                try:
                    with request_transaction():
                        user_id, username, new_session = auth.login(form.get('username'), form.get('password'), client)
                        if _admin_for(new_session) is None:
                            auth.logout(new_session)
                            return None
                    return new_session
                except AuthenticationFailed:
                    return None
                except TooManyRequests:
                    return 429
            new_session = await run_in_threadpool(attempt)
            if new_session == 429:
                return respond('<!doctype html><title>Too many attempts</title><p>Too many failed logins. Try again later.</p>', 429)
            if new_session:
                response = RedirectResponse('/admin', status_code=303)
                _set_session_cookie(response, new_session, settings)
                return response
            error = '<div class="msg bad">Login failed, or the user is not an administrator.</div>'
        return respond('<!doctype html><html lang="en"><head><meta charset="utf-8">'
                       '<meta name="viewport" content="width=device-width,initial-scale=1">'
                       '<title>Log in - Hydra admin</title><link rel="stylesheet" href="/admin/style.css"></head><body>'
                       '<form class="login" method="post" action="/admin/login"><h1>Hydra admin</h1>%s'
                       '<input type="text" name="username" placeholder="Username" autocomplete="username" required>'
                       '<input type="password" name="password" placeholder="Password" autocomplete="current-password" required>'
                       '<button>Log in</button></form></body></html>' % error,
                       401 if error else 200)

    def logout(request, session_id, admin, form):
        with request_transaction():
            auth.logout(session_id)
        response = RedirectResponse('/admin/login', status_code=303)
        response.delete_cookie(auth.COOKIE_NAME, path='/')
        return response

    return [
        Route('/admin/style.css', style, methods=['GET']),
        Route('/admin/login', login_form, methods=['GET', 'POST']),
        Route('/admin/logout', guard(logout, post=True), methods=['POST']),
        Route('/admin', guard(dashboard), methods=['GET']),
        Route('/admin/api', guard(api_page), methods=['GET']),
        Route('/admin/sessions', guard(sessions_page), methods=['GET']),
        Route('/admin/sessions/end', guard(action_endpoint(end_session, 'end session', sessions_page), post=True), methods=['POST']),
        Route('/admin/users', guard(users_page), methods=['GET']),
        Route('/admin/users/unlock', guard(action_endpoint(unlock, 'unlock user', users_page), post=True), methods=['POST']),
        Route('/admin/users/endsessions', guard(action_endpoint(end_sessions, 'end user sessions', users_page), post=True), methods=['POST']),
    ]
