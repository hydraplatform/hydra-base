"""
Create (or with --remove, delete) the throwaway administrator the replay logs in as, on the verified DEV
database. The random password is written to the file given (mode 0600), never printed.

    python tools/replay/replay_user.py PASSWORD_FILE [--remove]
"""
import os
import secrets
import sys
sys.path.insert(0, __file__.rsplit('/', 1)[0])
from common import dev_url

USERNAME = 'replay_admin'
path, remove = sys.argv[1], '--remove' in sys.argv

import hydra_base as hb
hb.db.connect(dev_url())
from hydra_base.db.model import User, Role
from hydra_base.lib import users
from hydra_base.lib.objects import JSONObject

existing = hb.db.DBSession.query(User).filter(User.username == USERNAME).first()
if remove:
    if existing is not None:
        users.delete_user(existing.id, user_id=1)
        hb.db.DBSession.commit()  #not commit_transaction(): that swallows errors
    print('removed' if existing is not None else 'nothing to remove')
    if os.path.exists(path):
        os.remove(path)
    sys.exit(0)

if existing is not None:
    print('exists (id %s); use --remove first to change the password' % existing.id)
    sys.exit(0)
password = secrets.token_urlsafe(18)
if os.path.lexists(path):
    os.remove(path)  #a leftover file may be world-readable or a symlink; the mode below only applies to a new file
fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0), 0o600)
with os.fdopen(fd, 'w') as f:
    f.write(password)
user = users.add_user(JSONObject({'username': USERNAME, 'password': password, 'display_name': 'replay'}), user_id=1)
hb.db.DBSession.flush()
admin = hb.db.DBSession.query(Role).filter(Role.code == 'admin').one()
users.set_user_role(user.id, admin.id, user_id=1)
hb.db.DBSession.commit()
print('created user id %s with the admin role' % user.id)
