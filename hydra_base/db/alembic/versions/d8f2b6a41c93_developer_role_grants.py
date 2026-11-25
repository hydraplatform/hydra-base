"""developer_role_grants

check_perm() used to allow everything, so ordinary users were never missing
permissions. Now that it denies, the 'developer' role (what almost every
ordinary user holds) needs everything the API requires of an ordinary user.
Also removes add_template, edit_template and delete_template from 'developer':
developers do not modify templates. Idempotent. Review the list before
applying it to a real database, and run the server first with
``[permissions] mode = audit`` to see what users actually need.

Revision ID: d8f2b6a41c93
Revises: c3a91d5e7f20
Create Date: 2026-11-18 00:00:00.000000

"""
import logging
from alembic import op
import sqlalchemy as sa

log = logging.getLogger(__name__)

revision = 'd8f2b6a41c93'
down_revision = 'c3a91d5e7f20'
branch_labels = None
depends_on = None

GRANTS = ('get_network', 'get_template', 'get_rules',
          'add_rules', 'update_rules', 'delete_rules', 'get_user')
REVOKES = ('add_template', 'edit_template', 'delete_template')


def upgrade():
    conn = op.get_bind()
    role = conn.execute(sa.text("select id from tRole where code = 'developer'")).first()
    if role is None:
        log.warning("No 'developer' role: nothing to grant")
        return
    for code in GRANTS:
        perm = conn.execute(sa.text("select id from tPerm where code = :c"), {'c': code}).first()
        if perm is None:
            log.warning("Permission %s does not exist: not granted", code)
            continue
        have = conn.execute(sa.text("select 1 from tRolePerm where role_id = :r and perm_id = :p"),
                            {'r': role[0], 'p': perm[0]}).first()
        if have is None:
            conn.execute(sa.text("insert into tRolePerm (role_id, perm_id) values (:r, :p)"),
                         {'r': role[0], 'p': perm[0]})


    for code in REVOKES:
        conn.execute(sa.text("delete from tRolePerm where role_id = :r and perm_id in "
                             "(select id from tPerm where code = :c)"), {'r': role[0], 'c': code})


def downgrade():
    pass  #grants are not removed automatically
