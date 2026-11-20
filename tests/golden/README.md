# Golden corpus

`corpus/legacy-spyne.json` is what the original Spyne hydra-server answered to the
sequence in `sequence.py`, recorded over HTTP from a fresh database.
`tests/server/test_golden_replay.py` replays the sequence against
`hydra_base.server` and compares. Anything that differs must be listed in
`ACCEPTED` there with a reason; an entry that stops matching also fails.

## Re-recording

The original server needs its own environment (Spyne, hydra_server). Start it on a
throwaway SQLite database, with the default users and units and `root` with an empty
password, then record:

    python tools/run_old_server.py sqlite:////tmp/old.db 18765   # in the original server's environment
    python -m tests.golden.record http://127.0.0.1:18765/json tests/golden/corpus/legacy-spyne.json

`tools/run_old_server.py` initialises the original server on the given database, creates the
default users, permissions and units, and serves it. It refuses any URI that is not `sqlite:///`.

Record on a fresh database each time (ids are part of the corpus).

## What the corpus does not cover

Only the endpoints in `sequence.py`. The new server returns whole objects, so extra fields are
allowed; a field the original sent that is now missing, or a changed type, only shows up for
endpoints that are recorded. Add steps for the endpoints your clients use.
