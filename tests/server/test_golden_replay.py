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
ABBR = ('abbr and info are not returned: hydra_base calls them abbreviation and description; '
        'clients update if they need them')
for label in ('get_dimension', 'get_unit', 'get_dimensions', 'get_units'):
    ACCEPTED[label] = [(r"(\[\d+\])?(\.units\[\d+\])?\.(abbr|info): missing .*", ABBR)]
EMPTY = 'empty fields (lists, "") are left unset, not filled in: blank data is wasted transfer'
for label in ('add_project', 'update_project'):
    ACCEPTED[label] = [(r"\.(appdata|attributes|attribute_data): .*", EMPTY)]
ACCEPTED['add_network'] = [(r"\.(attributes|ref_key|types): missing .*", EMPTY)]
#only whole empty lists and "" descriptions: never the fields inside a type or an attribute
LISTS = (r"(\.(links|nodes)\[\d+\])?\.(types|attributes): missing .*\(was \[\]\)", EMPTY)
DESCRIPTION = (r"(\.(links|nodes)\[\d+\])?\.description: '' \(str\) != None \(NoneType\)", EMPTY)
for label in ('get_node', 'get_link', 'update_node', 'update_link', 'update_network'):
    ACCEPTED[label] = [DESCRIPTION]
for label in ('add_node', 'add_group'):
    ACCEPTED[label] = [LISTS]
ACCEPTED['add_link'] = [LISTS, DESCRIPTION]
ACCEPTED['get_dataset'] = [(r"\.metadata: .*", 'metadata is a dict of strings, not a JSON string')]
ACCEPTED['get_user_by_name'] = [(r"\.password: missing .*", SECURITY + ' (the password hash)')]
ROLES = ('roleusers (and the exact roleperms) are not returned / differ: no client reads them, and the '
         'developer role has extra grants here (alembic d8f2b6a41c93)')
for label in ('get_all_roles', 'get_role_by_code'):
    ACCEPTED[label] = [(r"(\[\d+\])?\.role(users|perms)(\[\d+\])?(\.\w+)?: .*", ROLES)]
DATA = ('a dataset has a dict of metadata and its real value; the original sent a JSON string, and nothing '
        'for the value of get_resource_data (a default-argument bug there)')
for label in ('get_resource_data', 'get_node_data', 'get_resource_scenario'):
    ACCEPTED[label] = [(r"(\[\d+\])?\.cr_date: missing .*", 'the resource scenario has no cr_date'),
                       (r"(\[\d+\])?\.dataset\.(metadata|value): .*", DATA)]
ACCEPTED['get_network_extents'] = [(r"\.m(ax|in)_[xy]: .*", 'coordinates are numbers; the original sent them as text')]
ACCEPTED['get_project_by_network_id'] = [(r"\.(appdata|attributes|attribute_data|networks): .*",
                                          EMPTY + '; networks are not loaded')]
ACCEPTED['add_dataset'] = [(r"\.(cr_date|hidden|metadata): missing .*",
                            'not flushed, so database defaults are not yet filled in')]
ACCEPTED['update_rule'] = [(r"\.network_id: 1 \(int\) != None \(NoneType\)",
                            'fixed: updating a PROJECT rule wrote the project id into network_id'),
                           (r"\.ref_id: missing .*", 'ref_id was derived from ref_key by the original; the rule carries project_id / network_id / template_id')]
ACCEPTED['clone_scenario'] = [(r"\.resourcescenarios: list of 0 != list of 1",
                               'the clone is returned with its copied data')]
ACCEPTED['compare_scenarios'] = [(r"\.resourcescenarios: list of 1 != list of 0",
                                  'fixed in hydra_base: a child scenario inherits its parent\'s data (the old call '
                                  'passed a misspelt argument), so the same dataset is no longer a difference')]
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
