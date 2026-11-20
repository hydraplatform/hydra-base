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

## Use the original wire names

The sequence must use the parameter names the ORIGINAL server declares (`username`, `scen`, `net`,
`user_id`, `scenario_id` ...), not hydra_base's: Spyne silently ignores a name it does not know, so
a wrong one records a reply to a call the client never made. Check them with the original's
`hydra_server/server/*.py` signatures (the replay then also tests `legacy_params`).

## Broken on the original server (so not in the corpus)

`add_template`, `search_datasets`, `get_failed_login_count`, `get_remaining_login_attempts`,
`reset_failed_logins` and `update_user_password` (a `username` argument passed twice),
`get_scenarios` (no such library function), `get_user_roles` (rejects its own argument),
`update_resourcedata` (`'dict' object has no attribute 'dataset'`), and `add_scenario` /
`update_scenario` (`Unrecognised value`). The new server implements these from hydra_base.
