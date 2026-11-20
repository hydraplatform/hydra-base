# Side-by-side replay against real data (#337)

Runs the ORIGINAL Spyne server and `hydra_base.server` on the same database and compares their
answers to the same read-only calls. Needs the original server's environment (e.g. the HWI live
venv) and this one.

**Safety.** `common.dev_url()` builds the connection URL from the dev ini and refuses unless the
server it would reach answers `@@port = 3307` and a `@@datadir` under `/var/lib/mysql-backup`
(the development copy: never production, never the default local MySQL, never the replica). The
password is never printed or put on a command line. The comparison itself makes only `get_*` calls,
and samples ids in a `READ ONLY` session.

What does touch the database: connecting creates the `tUserSession` table if missing (the new
server's `create_all`); the original server creates its Beaker session table; `replay_user.py`
adds a throwaway admin, `replay_admin`, and removes it again with `--remove`; each login updates
that user's `last_login`.

```
PW=/some/private/file
python tools/replay/replay_user.py $PW                       # this repo's venv
mkdir -p /tmp/rp/old /tmp/rp/new                              # separate caches (see below)
TMPDIR=/tmp/rp/old <original venv>/bin/python tools/replay/serve_old.py 18801 &
TMPDIR=/tmp/rp/new python tools/replay/serve_new.py 18802 &
python tools/replay/compare.py http://127.0.0.1:18801/json http://127.0.0.1:18802/json $PW \
        --networks 60 --seed 2 --out result.json
python tools/replay/replay_user.py $PW --remove
```

**Give each server its own `TMPDIR`.** Templates and project lists are cached with diskcache in
the system temp directory. Two servers sharing it return each other's cached objects, and the
differences you see are then not real.

The report lists accepted differences (with reasons), then unexplained ones grouped by function,
path and kind, then timings. Use the original server's parameter names in `calls()`: it silently
ignores names it does not know.
