import tempfile
import time

import hydra_base as hb
from hydra_base.api import load_api
from hydra_base.server.permissions_report import report, required_by_function


def test_report_lists_what_each_role_would_lose():
    url = 'sqlite:///%s/permreport_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    hb.db.connect(url)
    try:
        from hydra_base.util import hdb
        hdb.create_default_users_and_perms()
        hdb.make_root_user()
        hb.db.commit_transaction()
        registry = load_api()
        needs, unchecked = required_by_function(registry)
        assert needs['add_user'] == ('add_user',) and 'whoami' in unchecked
        text = report(hb.db.DBSession, registry)
        assert "Role 'admin'" in text and "Role 'grad'" in text
        admin = text.split("Role 'admin'")[1].split('\nRole')[0]
        assert '0 API function(s) would be refused' in admin
        developer = text.split("Role 'developer'")[1].split('\nRole')[0]
        assert 'needs add_user' in developer and 'needs get_network' not in developer
    finally:
        hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)
