"""
Record the sequence against a running server over HTTP:

    python -m tests.golden.record http://127.0.0.1:18765/json tests/golden/corpus/legacy-spyne.json

Uses only the standard library + requests, so it can run in the old server's
environment. The server must have a fresh database (default users and units, root with an
empty password), which is what the original server's ``initialize`` plus
``hdb.create_default_*`` give.
"""
import sys

import requests

from . import runner
from .sequence import SEQUENCE


def sender(url):
    session = requests.Session()

    def send(function, args):
        resp = session.post(url, json={function: args}, timeout=120)
        try:
            body = resp.json()
        except ValueError:
            body = resp.text
        return resp.status_code, body
    return send


if __name__ == '__main__':
    url, out = sys.argv[1], sys.argv[2]
    steps = runner.run(SEQUENCE, sender(url))
    runner.dump(steps, out)
    bad = [s['label'] for s in steps if s['status'] >= 500]
    print('recorded %d steps to %s; %d server errors%s' % (len(steps), out, len(bad), ': ' + ', '.join(bad) if bad else ''))
