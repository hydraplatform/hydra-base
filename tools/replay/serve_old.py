"""
Serve the ORIGINAL Spyne hydra-server on the verified DEV database copy (run in the original's environment):

    python tools/replay/serve_old.py 18801

Note: with a MySQL database the original stores its Beaker sessions in the database (it creates a table).
"""
import sys
sys.path.insert(0, __file__.rsplit('/', 1)[0])
from common import dev_url

port = int(sys.argv[1])
url = dev_url()
from hydra_server import initialize
import hydra_base as hb
application, api = initialize(url)
#the old library appends charset options to the URL, so check what the engine really connected to
db_port, datadir = hb.db.engine.connect().exec_driver_sql('SELECT @@port, @@datadir').fetchone()
assert db_port == 3307 and datadir.startswith('/var/lib/mysql-backup'), (db_port, datadir)
from cheroot.wsgi import Server
server = Server(('127.0.0.1', port), application, numthreads=4)
print('READY', flush=True)
server.start()
