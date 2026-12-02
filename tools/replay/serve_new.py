"""
Serve hydra_base.server on the verified DEV database copy:

    python tools/replay/serve_new.py 18802

Connecting runs ``create_all(checkfirst=True)``: the only change to the database is the new
``tUserSession`` table, if it is missing.
"""
import sys
sys.path.insert(0, __file__.rsplit('/', 1)[0])
from common import dev_url

port = int(sys.argv[1])
import uvicorn
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
app = create_app(Settings(db_url=dev_url(), login_max_failures=1000))
print('READY', flush=True)
uvicorn.run(app, host='127.0.0.1', port=port, log_level='warning')
