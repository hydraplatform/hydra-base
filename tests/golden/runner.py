"""
Record, and compare, what a hydra server answers to a fixed sequence of calls.

The sequence (``sequence.py``) is run against a fresh database. Each step's
request and the server's reply (HTTP status and JSON body) is recorded. The
corpus in ``corpus/legacy-spyne.json`` was recorded from the original Spyne
hydra-server; ``test_golden_replay`` runs the same sequence against
hydra_base.server and compares.

Replies are compared after ``normalise``: values that legitimately differ
between runs (timestamps, session ids) are masked, everything else must match.
"""
import json
import re

#keys whose values differ between runs
VOLATILE_KEYS = {'password', 'cr_date', 'created_at', 'updated_at', 'last_login', 'last_edit', 'last_seen',
                 'timestamp', 'session_id',
                 'hash'}  #dataset content hash: the algorithm differs between hydra_base versions
#the original server wrote 'YYYY-MM-DD HH:MM:SS'; any other timestamp format is a difference
TIMESTAMP = re.compile(r'^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$')


class Ref:
    """The value at ``path`` in the reply of an earlier step."""
    def __init__(self, step, path=''):
        self.step, self.path = step, path

    def resolve(self, replies):
        try:
            value = replies[self.step]['body']
            for part in filter(None, re.split(r'[.\[\]]', self.path)):
                value = value[int(part)] if isinstance(value, list) else value[part]
            return value
        except (KeyError, IndexError, TypeError):
            return None  #the earlier step failed; the dependent call is recorded with null


def resolve(value, replies):
    if isinstance(value, Ref):
        return value.resolve(replies)
    if isinstance(value, dict):
        return {k: resolve(v, replies) for k, v in value.items()}
    if isinstance(value, list):
        return [resolve(v, replies) for v in value]
    return value


def run(sequence, send):
    """
    Run ``sequence`` (a list of ``(label, function, args)``). ``send(function, args)`` must
    return ``(status, body)`` where body is parsed JSON (or the raw text if it is not JSON).
    Returns the list of recorded steps.
    """
    replies, recorded = {}, []
    for label, function, args in sequence:
        request = resolve(args, replies)
        status, body = send(function, request)
        replies[label] = {'status': status, 'body': body}
        recorded.append({'label': label, 'function': function, 'request': request,
                         'status': status, 'body': body})
    return recorded


def normalise(value, key=None):
    if key in VOLATILE_KEYS:
        return '<volatile>'
    if isinstance(value, dict):
        return {k: normalise(v, k) for k, v in sorted(value.items())}
    if isinstance(value, list):
        return [normalise(v) for v in value]
    if isinstance(value, str) and TIMESTAMP.match(value):
        return '<timestamp>'
    return value


def differences(expected, actual, path=''):
    """Human-readable list of where two normalised values differ."""
    out = []
    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)) \
            and not isinstance(expected, bool) and not isinstance(actual, bool):
        #0 and 0.0 are the same number to every JSON consumer
        return [] if expected == actual else ['%s: %r != %r' % (path or '.', expected, actual)]
    if type(expected) is not type(actual):
        #numbers: 1 and 1.0 and "1" are different on the wire, so report them
        out.append('%s: %r (%s) != %r (%s)' % (path or '.', expected, type(expected).__name__,
                                                  actual, type(actual).__name__))
    elif isinstance(expected, dict):
        for k in sorted(set(expected) | set(actual)):
            if k not in actual:
                out.append('%s.%s: missing from the new reply (was %r)' % (path, k, expected[k]))
            elif k not in expected:
                out.append('%s.%s: extra in the new reply (%r)' % (path, k, actual[k]))
            else:
                out += differences(expected[k], actual[k], '%s.%s' % (path, k))
    elif isinstance(expected, list):
        if len(expected) != len(actual):
            out.append('%s: list of %d != list of %d' % (path, len(expected), len(actual)))
        for i, (e, a) in enumerate(zip(expected, actual)):
            out += differences(e, a, '%s[%d]' % (path, i))
    elif expected != actual:
        out.append('%s: %r != %r' % (path or '.', expected, actual))
    return out


def compare(expected_steps, actual_steps, allow_extra=False):
    """
    Return ``{label: [differences]}`` for steps whose status or normalised body differ.
    With ``allow_extra`` a field the new reply has and the recording lacks is not a
    difference: the new server returns whole objects, the original trimmed them.
    """
    problems = {}
    for exp, act in zip(expected_steps, actual_steps):
        diffs = []
        if exp['status'] != act['status']:
            diffs.append('status %s != %s' % (exp['status'], act['status']))
        diffs += differences(normalise(exp['body']), normalise(act['body']))
        if allow_extra:
            diffs = [d for d in diffs if ': extra in the new reply' not in d]
        if diffs:
            problems[exp['label']] = diffs
    if len(expected_steps) != len(actual_steps):
        problems['(sequence)'] = ['%d steps recorded, %d replayed' % (len(expected_steps), len(actual_steps))]
    return problems


def dump(steps, path):
    with open(path, 'w') as f:
        json.dump(steps, f, indent=1, sort_keys=True, default=str)
        f.write('\n')


def load(path):
    with open(path) as f:
        return json.load(f)
