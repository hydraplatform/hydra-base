"""
Replay the golden sequence against hydra_base.server and compare with what the
original Spyne hydra-server answered (tests/golden/corpus/legacy-spyne.json).
"""
import os
import tempfile
import time

import pytest
from starlette.testclient import TestClient

import hydra_base as hb
from hydra_base.server.app import create_app
from hydra_base.server.config import Settings
from tests.golden import runner
from tests.golden.sequence import SEQUENCE

CORPUS = os.path.join(os.path.dirname(__file__), '..', 'golden', 'corpus', 'legacy-spyne.json')


@pytest.fixture(scope='module')
def replayed():
    url = 'sqlite:///%s/golden_%d.db' % (tempfile.gettempdir(), int(time.time() * 1000))
    assert url.startswith('sqlite:')
    app = create_app(Settings(db_url=url))
    from hydra_base.util import hdb
    hdb.create_default_users_and_perms()
    hdb.create_default_units_and_dimensions()
    hdb.make_root_user()
    hb.db.commit_transaction()
    hb.db.close_session()
    client = TestClient(app)

    def send(function, args):
        r = client.post('/json', json={function: args})
        try:
            return r.status_code, r.json()
        except ValueError:
            return r.status_code, r.text

    yield runner.run(SEQUENCE, send)
    hb.db.DeclarativeBase.metadata.drop_all(hb.db.engine)


#Replies are whole objects, so fields the original trimmed away are extra in the new reply and
#are not differences (allow_extra). What follows is every other deliberate difference:
#a field missing or changed, or a different status.
#{step label: [(regular expression for the difference line, reason)]}. A line that
#matches nothing here fails the test, and so does an entry that no longer matches.
SECURITY = 'security: the original server disclosed this'
AUTH = ('the authentication failure is now one uniform 401 (Client.AuthenticationError); the original '
        'told apart unknown users from wrong passwords in the message and answered 500')
STATUS = 'a proper HTTP status (404 / 400 / 401) instead of 500; the fault code and text are as before'
LIB = 'hydra_base (the library) now returns this; the original server passed it through'

ACCEPTED = {
    'login_wrong_password': [(r'.*', AUTH)],
    'login_unknown_user': [(r'.*', AUTH)],
    'after_logout': [(r'status 500 != 401', 'no session is a 401'),
                     (r"\.faultcode: 'No Session!' != 'Client.AuthenticationError'", AUTH),
                     (r"\.faultstring: 'Fault' != .*", AUTH)],
    'add_user': [(r"\.password: missing .*", SECURITY + ' (the password hash)')],
    'get_project_missing': [(r'status 500 != 404', STATUS)],
    'get_network_missing': [(r'status 500 != 404', STATUS)],
    'get_project_no_arguments': [(r'status 500 != 400', STATUS),
                                 (r"\.faultcode: .*", 'a missing argument is now reported as such, instead of '
                                  "'Project None not found'"),
                                 (r"\.faultstring: .*", 'as above')],
}
FULL = 'whole objects are returned: Spyne filled this declared field with a default or derived it; hydra_base has no such field'
for label in ('get_dimension', 'get_unit'):
    ACCEPTED[label] = [(r"(\.units\[\d+\])?\.(abbr|info): missing .*", 'abbr and info are not returned: hydra_base calls them abbreviation and description; clients update if they need them')]
ACCEPTED['add_project'] = [(r"\.(appdata|attributes): missing .*", FULL)]
ACCEPTED['update_project'] = [(r"\.(appdata|attributes|attribute_data): .*", FULL)]
ACCEPTED['add_network'] = [(r"\.(attributes|ref_key|types): missing .*", FULL)]
for label in ('get_node', 'get_link', 'add_node', 'update_node'):
    ACCEPTED[label] = [(r"\.(types|attributes|description)(\[\d+\]\.\w+)?: .*", FULL + '; description is null where Spyne wrote an empty string')]
ACCEPTED['get_dataset'] = [(r"\.metadata: .*", 'metadata is a dict of strings, not a JSON string')]

for label in ('get_network', 'get_network_with_attributes'):
    ACCEPTED[label] = [(r"\.scenarios\[\d+\]\.resourcescenarios\[\d+\]\.dataset\.value: 5 \(int\) != '5' \(str\)",
                        'a dataset value is returned as the stored text; the original (via JSONObject) turned '
                        "digit-only text into a number, so '007' became 7")]


def unexplained(problems):
    """Split ``compare``'s differences into those not covered by ACCEPTED, and ACCEPTED entries never used."""
    import re
    used, left = set(), {}
    for label, diffs in problems.items():
        for line in diffs:
            for i, (pattern, _) in enumerate(ACCEPTED.get(label, [])):
                if re.fullmatch(pattern, line):
                    used.add((label, i))
                    break
            else:
                left.setdefault(label, []).append(line)
    stale = ['%s: %s' % (label, pattern) for label, entries in ACCEPTED.items()
             for i, (pattern, _) in enumerate(entries) if (label, i) not in used]
    return left, stale


def test_replay_against_the_corpus(replayed):
    problems = runner.compare(runner.load(CORPUS), replayed, allow_extra=True)
    left, stale = unexplained(problems)
    report = '\n'.join('%s\n    %s' % (label, '\n    '.join(diffs[:12])) for label, diffs in left.items())
    assert not left, '\nreplies differ from the original server:\n' + report
    assert not stale, '\naccepted differences that no longer occur (remove them): ' + ', '.join(stale)
