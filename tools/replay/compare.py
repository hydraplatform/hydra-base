"""
Side-by-side replay: send the same READ-ONLY calls to the original Spyne server and to hydra_base.server, both
running on the verified DEV database copy, and report how the replies differ.

    python tools/replay/compare.py OLD_URL NEW_URL PASSWORD_FILE [--networks N] [--seed S] [--out FILE]
    e.g. python tools/replay/compare.py http://127.0.0.1:18801/json http://127.0.0.1:18802/json pw

Only get_* style calls are made (plus the logins). Ids are sampled with read-only SELECTs from the dev database
(``common.connection`` refuses anything that is not the 127.0.0.1:3307 backup instance).

The report groups differences by pattern (function, path with list indexes removed, kind), so one systematic
difference is one row. Differences already decided as acceptable are counted separately (GLOBAL_ACCEPTED).
"""
import argparse
import json
import os
import random
import re
import statistics
import sys
import time
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..'))

import requests

from common import connection
from tests.golden import runner

#differences already decided as acceptable (see doc/server/differences.md); matched against each difference line
GLOBAL_ACCEPTED = [
    (r".*\.password: missing .*", 'the password hash is never returned'),
    (r".*\.(abbr|info): missing .*", 'abbr / info are not returned (abbreviation / description are)'),
    (r".*: missing from the new reply \(was (\[\]|\{\}|'')\)", 'empty fields are left unset'),
    (r".*\.(description|name|layout|appdata|projection): None \(NoneType\) != .*", 'None where the original wrote a default'),
    (r".*\.description: '' \(str\) != None \(NoneType\)", 'null where the original wrote ""'),
    (r".*\.metadata: .* \(str\) != .* \(dict\)", 'metadata is a dict, not a JSON string'),
    (r".*\.cr_date: missing .*", 'cr_date not on resource scenarios'),
    (r".*\.value: .* \((int|float)\) != .* \(str\)", 'a dataset value is the stored text; the original turned digit-only text into a number'),
    (r".*\.value: '(-?\d+)\.0' != '\1'", 'the original coerced stored text such as -15 to a float (-15.0)'),
    (r".*\.m(ax|in)_[xy]: '.*' \(str\) != .* \(float\)", 'extents are numbers'),
    (r".*\.layout: .* \(str\) != .* \(dict\)|.*\.layout: .* \(dict\) != .* \(str\)", 'layout is parsed to a dict'),
    (r".*\.roleusers: missing .*", 'roleusers is not returned (no client reads it)'),
]

#every difference in these functions is accepted
FUNCTION_ACCEPTED = {
    'get_template_attributes': 'the original joined Attr.id to TypeAttr.id and returned the wrong attributes; '
                               'the new one returns the template\'s attributes',
}
#differences accepted for one function only: {function: [(regex, reason)]}
PER_FUNCTION = {
    'get_project_by_network_id': [(r".*\.(networks|appdata|attributes|attribute_data): .*", 'networks are not loaded; empty fields unset')],
}


def sample(cur, networks, rng):
    def q(sql, args=()):
        cur.execute(sql, args)
        return cur.fetchall()
    chosen = q("SELECT id, project_id FROM tNetwork WHERE status='A' ORDER BY RAND() LIMIT 400")
    ids = [r[0] for r in chosen]
    counts = dict(q("SELECT network_id, COUNT(*) FROM tNode WHERE network_id IN (%s) GROUP BY network_id"
                    % ','.join(map(str, ids))))
    small = [r for r in chosen if 0 < counts.get(r[0], 0) <= 30]
    medium = [r for r in chosen if 30 < counts.get(r[0], 0) <= 1500]
    picked = small[:networks] + medium[:max(2, networks // 4)]
    out = []
    for nid, pid in picked:
        scen = q("SELECT id FROM tScenario WHERE network_id=%s AND status='A' LIMIT 1", (nid,))
        node = q("SELECT id FROM tNode WHERE network_id=%s LIMIT 1", (nid,))
        link = q("SELECT id FROM tLink WHERE network_id=%s LIMIT 1", (nid,))
        item = {'network_id': nid, 'project_id': pid, 'nodes': counts.get(nid, 0),
                'scenario_id': scen[0][0] if scen else None,
                'node_id': node[0][0] if node else None, 'link_id': link[0][0] if link else None}
        name = q("SELECT name FROM tNetwork WHERE id=%s", (nid,))
        item['name'] = name[0][0]
        if item['scenario_id']:
            ds = q("SELECT dataset_id FROM tResourceScenario WHERE scenario_id=%s LIMIT 1", (item['scenario_id'],))
            item['dataset_id'] = ds[0][0] if ds else None
        out.append(item)
    return {
        'networks': out,
        'projects': [r[0] for r in q("SELECT id FROM tProject ORDER BY RAND() LIMIT 15")],
        'templates': q("SELECT id, name FROM tTemplate"),
        'templatetypes': [r[0] for r in q("SELECT id FROM tTemplateType ORDER BY RAND() LIMIT 15")],
        'attrs': [r[0] for r in q("SELECT id FROM tAttr ORDER BY RAND() LIMIT 15")],
        'users': q("SELECT id, username FROM tUser ORDER BY RAND() LIMIT 8"),
    }


def calls(s):
    """The read-only calls: (label, function, args). Uses the ORIGINAL server's wire names."""
    out = [('get_dimensions', 'get_dimensions', {}), ('get_units', 'get_units', {}),
           ('get_all_roles', 'get_all_roles', {}), ('get_templates', 'get_templates', {}),
           ('get_rule_type_definitions', 'get_rule_type_definitions', {}),
           ('get_all_users', 'get_all_users', {}), ('get_projects', 'get_projects', {})]
    for pid in s['projects']:
        out += [('get_project', 'get_project', {'project_id': pid}),
                ('get_all_project_owners', 'get_all_project_owners', {'project_ids': [pid]}),
                ('get_resource_rules', 'get_resource_rules', {'ref_key': 'PROJECT', 'ref_id': pid})]
    for pid in s['projects'][:6]:
        out.append(('get_networks', 'get_networks', {'project_id': pid, 'include_data': 'N'}))
    for n in s['networks']:
        nid, small = n['network_id'], n['nodes'] <= 30
        out += [('get_network_no_data', 'get_network', {'network_id': nid, 'include_data': 'N'}),
                ('get_all_network_attributes', 'get_all_network_attributes', {'network_id': nid}),
                ('get_network_attributes', 'get_network_attributes', {'network_id': nid}),
                ('get_network_extents', 'get_network_extents', {'network_id': nid}),
                ('get_project_by_network_id', 'get_project_by_network_id', {'network_id': nid}),
                ('get_all_network_owners', 'get_all_network_owners', {'network_ids': [nid]}),
                ('network_exists', 'network_exists', {'project_id': n['project_id'], 'network_name': n['name']})]
        if small and n['scenario_id']:
            out += [('get_network', 'get_network', {'network_id': nid}),
                    ('get_scenario', 'get_scenario', {'scenario_id': n['scenario_id']}),
                    ('get_network_data', 'get_network_data', {'network_id': nid, 'scenario_id': n['scenario_id']})]
        if n['node_id']:
            out += [('get_node', 'get_node', {'node_id': n['node_id']}),
                    ('get_resource_attributes', 'get_resource_attributes',
                     {'ref_key': 'NODE', 'ref_id': n['node_id']})]
            if small and n['scenario_id']:
                out.append(('get_node_data', 'get_node_data', {'node_id': n['node_id'],
                                                              'scenario_id': n['scenario_id']}))
        if n['link_id']:
            out.append(('get_link', 'get_link', {'link_id': n['link_id']}))
        if n.get('dataset_id'):
            out.append(('get_dataset', 'get_dataset', {'dataset_id': n['dataset_id']}))
    for tid, name in s['templates']:
        out += [('get_template', 'get_template', {'template_id': tid}),
                ('get_template_by_name', 'get_template_by_name', {'template_name': name}),
                ('get_template_attributes', 'get_template_attributes', {'template_id': tid})]
    for tt in s['templatetypes']:
        out.append(('get_templatetype', 'get_templatetype', {'type_id': tt}))
    for a in s['attrs']:
        out.append(('get_attribute_by_id', 'get_attribute_by_id', {'attr_id': a}))
    for uid, uname in s['users']:
        out += [('get_username', 'get_username', {'uid': uid}),
                ('get_user_by_name', 'get_user_by_name', {'username': uname})]
    return out


def login(url, password):
    session = requests.Session()
    r = session.post(url, json={'login': {'username': 'replay_admin', 'password': password}}, timeout=120)
    assert r.status_code == 200, 'login failed on %s: %s' % (url, r.status_code)
    return session


def send(session, url, function, args):
    started = time.time()
    try:
        r = session.post(url, json={function: args}, timeout=600)
        try:
            body = r.json()
        except ValueError:
            body = r.text
        return r.status_code, body, time.time() - started
    except requests.RequestException as exc:
        return 0, {'client_error': str(exc)}, time.time() - started


def kind_of(line):
    if line.startswith('status'):
        return 'status'
    if 'missing from the new reply' in line:
        return 'missing'
    if ': list of ' in line:
        return 'list length'
    if re.search(r'\(\w+\) != .* \(\w+\)$', line):
        return 'type'
    return 'value'


def pattern_of(function, line):
    path = line.split(': ', 1)[0] if not line.startswith('status') else 'status'
    return (function, re.sub(r'\[\d+\]', '[]', path), kind_of(line))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('old_url')
    ap.add_argument('new_url')
    ap.add_argument('password_file')
    ap.add_argument('--networks', type=int, default=20)
    ap.add_argument('--seed', type=int, default=1)
    ap.add_argument('--out')
    args = ap.parse_args()
    password = open(args.password_file).read().strip()
    rng = random.Random(args.seed)

    conn = connection()
    cur = conn.cursor()
    cur.execute('SET SESSION TRANSACTION READ ONLY')
    s = sample(cur, args.networks, rng)
    conn.close()
    plan = calls(s)
    print('sampled %d networks, %d calls' % (len(s['networks']), len(plan)), flush=True)

    old, new = login(args.old_url, password), login(args.new_url, password)
    patterns = defaultdict(lambda: {'n': 0, 'example': None, 'labels': set()})
    accepted = defaultdict(int)
    times = defaultdict(lambda: ([], []))
    raw = []
    for i, (label, function, request) in enumerate(plan):
        so, bo, to = send(old, args.old_url, function, request)
        sn, bn, tn = send(new, args.new_url, function, request)
        times[function][0].append(to)
        times[function][1].append(tn)
        diffs = []
        if so != sn:
            diffs.append('status %s != %s' % (so, sn))
        diffs += runner.differences(runner.normalise(bo), runner.normalise(bn))
        diffs = [d for d in diffs if ': extra in the new reply' not in d]
        for d in diffs:
            reason = FUNCTION_ACCEPTED.get(function) or next(
                (why for rx, why in GLOBAL_ACCEPTED + PER_FUNCTION.get(function, []) if re.fullmatch(rx, d)), None)
            if reason:
                accepted[reason] += 1
                continue
            p = patterns[pattern_of(function, d)]
            p['n'] += 1
            p['example'] = p['example'] or ('%s %s -> %s' % (json.dumps(request)[:90], d[:240], ''))
            p['labels'].add(label)
        raw.append({'label': label, 'function': function, 'request': request, 'old': so, 'new': sn,
                    'differences': len(diffs)})
        if (i + 1) % 25 == 0:
            print('  %d / %d' % (i + 1, len(plan)), flush=True)

    print('\n=== %d calls; accepted differences: %d ===' % (len(plan), sum(accepted.values())))
    for why, n in sorted(accepted.items(), key=lambda kv: -kv[1]):
        print('  %6d  %s' % (n, why))
    print('\n=== unexplained differences (%d patterns) ===' % len(patterns))
    for (function, path, kind), p in sorted(patterns.items(), key=lambda kv: -kv[1]['n']):
        print('%5d  %-28s %-8s %s' % (p['n'], function, kind, path))
        print('        e.g. %s' % p['example'])
    print('\n=== time per function (median seconds, old / new) ===')
    for function, (to, tn) in sorted(times.items(), key=lambda kv: -sum(kv[1][0])):
        print('  %-30s n=%-3d  %7.3f / %7.3f' % (function, len(to), statistics.median(to), statistics.median(tn)))
    print('  total  old %.1fs  new %.1fs' % (sum(sum(v[0]) for v in times.values()),
                                          sum(sum(v[1]) for v in times.values())))
    if args.out:
        with open(args.out, 'w') as f:
            json.dump({'sample': s, 'calls': raw}, f, indent=1, default=str)


if __name__ == '__main__':
    main()
