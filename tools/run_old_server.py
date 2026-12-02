"""Run the ORIGINAL Spyne hydra-server against a throwaway sqlite database."""
import sys
db_uri, port = sys.argv[1], int(sys.argv[2])
assert db_uri.startswith('sqlite:///'), 'refusing: only sqlite databases'
from hydra_server import initialize
import hydra_base as hb
application, api = initialize(db_uri)
assert hb.db.hydra_db_url.startswith('sqlite'), 'refusing: connected to something that is not sqlite'
from hydra_base.util import hdb
hdb.create_default_users_and_perms()
hdb.create_default_units_and_dimensions()
hdb.make_root_user()
hb.db.commit_transaction()
hb.db.close_session()
from cheroot.wsgi import Server
server = Server(('127.0.0.1', port), application, numthreads=4)
print('READY', flush=True)
server.start()
