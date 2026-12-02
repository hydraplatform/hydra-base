"""
``hydra-api-server permissions``: a read-only report to run against a database
before permission enforcement is switched on.

For each role, lists the API functions that need a permission the role does
not have (so users holding only that role would now be refused), with the
number of users affected. Also lists functions with no permission check at all
(they rely on per-object ownership checks inside the function).

Uses the connection in HYDRA_DB_URL / hydra.ini. Makes no changes.
"""
import re

from .. import db
from ..api import load_api


def required_roles_by_function(registry):
    """Functions guarded by ``@required_role``: {name: (role codes, all needed)}"""
    return {e.name: tuple(e.func.required_roles) for e in registry.entries()
            if getattr(e.func, 'required_roles', None)}


def required_by_function(registry):
    needs, unchecked = {}, []
    for entry in registry.entries():
        perms = getattr(entry.func, 'required_perms', None)
        if perms is None:
            if not getattr(entry.func, 'required_roles', None):  #a role check is a check
                unchecked.append(entry.name)
            continue
        needs[entry.name] = tuple(re.sub(r' \(unless.*', '', p) for p in perms)
    return needs, sorted(unchecked)


def report(session, registry):
    from sqlalchemy import func
    from ..db.model import Perm, Role, RolePerm, RoleUser
    needs, unchecked = required_by_function(registry)
    role_needs = required_roles_by_function(registry)
    defined = {p.code for p in session.query(Perm)}
    lines = []
    undefined = sorted({c for ps in needs.values() for c in ps} - defined)
    if undefined:
        lines.append("Permissions required by the API but not defined in tPerm (always denied): %s" % ', '.join(undefined))
    holders = dict(session.query(RoleUser.role_id, func.count()).group_by(RoleUser.role_id).all())
    for role in session.query(Role).order_by(Role.code):
        have = {rp.perm.code for rp in role.roleperms}
        n = holders.get(role.id, 0)
        denied = {}
        for fn, ps in needs.items():
            missing = [p for p in ps if p not in have]
            if missing:
                denied[fn] = missing
        for fn, codes in role_needs.items():  #needs the named role itself
            if any(c != role.code for c in codes):
                denied[fn] = ['role ' + '+'.join(c for c in codes if c != role.code)]
        lines.append("\nRole %r: %d user(s), %d permission(s); %d API function(s) would be refused:" %
                     (role.code, n, len(have), len(denied)))
        by_perm = {}
        for fn, missing in denied.items():
            by_perm.setdefault(tuple(missing), []).append(fn)
        for missing, fns in sorted(by_perm.items()):
            lines.append("  needs %s: %s" % (' + '.join(missing), ', '.join(sorted(fns))))
    no_role = session.query(func.count()).select_from(__import__('hydra_base').db.model.User).filter(
        ~__import__('hydra_base').db.model.User.id.in_(session.query(RoleUser.user_id))).scalar()
    lines.append("\nUsers with no role at all: %d (refused everything that needs a permission)" % no_role)
    lines.append("\n%d API functions have no permission check (ownership is checked inside them):" % len(unchecked))
    lines.append("  " + ', '.join(unchecked))
    return '\n'.join(lines)


def main():
    from .config import load_settings
    settings = load_settings()
    registry = load_api()
    db.connect(settings.db_url)
    try:
        print(report(db.DBSession, registry))
    finally:
        db.DBSession.rollback()
        db.DBSession.remove()
    return 0
