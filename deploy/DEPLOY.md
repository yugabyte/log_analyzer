# Deploying on lincoln

The web server (`log_analyzer_server.service`, port 5001) runs under gunicorn
from a venv inside the checkout, `/opt/support/tools/log_analyzer/.venv`
(`/home/support/tools` is a symlink to `/opt/support/tools`). Before this
change it ran on system Python 3.10 with packages from `~support/.local`,
which Ubuntu 24.04 (Python 3.12, PEP 668) cannot provide.

Pinned runtime dependencies are in `requirements-deploy.txt`. They have been
tested on Python 3.10 (Ubuntu 22.04) and 3.12 (Ubuntu 24.04).

Run the checkout steps as `support`. The `sudo` steps need a lincoln admin.

## 1. Switch the checkout and build the venv

```bash
cd /opt/support/tools/log_analyzer
git status --short
#   expected:  M server_config.json, M */__pycache__/*.cpython-310.pyc, ?? webserver/nohup.out
# Back up the pre-venv state once. If you repeat this step, the existing backups
# are kept, so the rollback still returns to the original state.
[ -e ~/log_analyzer.prev_head ] || git rev-parse HEAD > ~/log_analyzer.prev_head
[ -e ~/log_analyzer.server_config.json.bak ] || cp -p server_config.json ~/log_analyzer.server_config.json.bak

# The .pyc files were committed by mistake and are removed by this branch.
# Discard their local changes so that git can switch the checkout.
git checkout -- $(git ls-files '*.pyc')

git fetch origin
git checkout <branch-with-this-change>    # tablet-report once merged: git pull --ff-only
git diff server_config.json               # the local "host": "lincoln", "port": 5001 must still be there

/usr/bin/python3 -m venv .venv            # on 24.04 this needs: sudo apt install python3-venv
.venv/bin/pip install -r requirements-deploy.txt
.venv/bin/pip check
```

Smoke-test the venv on a spare port before touching the service:

```bash
cd /opt/support/tools/log_analyzer/webserver
../.venv/bin/gunicorn --workers 1 --bind 127.0.0.1:5099 app:app & sleep 3
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:5099/                      # 200
curl -s 'http://127.0.0.1:5099/api/search_reports?q=yb' | head -c 200; echo         # JSON with "reports"
kill %1
```

`/` returns 200 even when PostgreSQL is unreachable. `/api/search_reports`
returns `{"error": "Database error"}` with status 500 in that case, so use it to check the
database connection.

## 2. Swap the unit

```bash
# Keep the first backup if this step is repeated, so it always holds the old unit.
sudo test -e /etc/systemd/system/log_analyzer_server.service.pre-venv \
  || sudo cp -p /etc/systemd/system/log_analyzer_server.service /etc/systemd/system/log_analyzer_server.service.pre-venv
sudo install -m 644 /opt/support/tools/log_analyzer/deploy/log_analyzer_server.service /etc/systemd/system/log_analyzer_server.service
sudo systemctl daemon-reload
sudo systemctl restart log_analyzer_server
```

## 3. Verify

```bash
systemctl is-active log_analyzer_server                                   # active
ps -o args= -C gunicorn | grep 5001 | head -1                             # .../log_analyzer/.venv/bin/python3 .../.venv/bin/gunicorn ...
curl -s -o /dev/null -w '%{http_code}\n' http://localhost:5001/            # 200
curl -s 'http://localhost:5001/api/search_reports?q=yb' | head -c 200; echo
journalctl -u log_analyzer_server -n 30 --no-pager                        # no tracebacks
```

Open a known report in a browser at `http://lincoln:5001/reports/<uuid>` and a
tablet report at `http://lincoln:5001/tablet-report?db=/path/to/file.sqlite`.

## 4. Roll back

Rollback works only while Python 3.10 and `~support/.local` still exist, that
is, before the OS upgrade.

```bash
# Run by an admin. The checkout belongs to support, and step 1 saved the old
# HEAD in support's home, so read it from there and run git as support.
sudo -u support git -C /opt/support/tools/log_analyzer checkout "$(sudo cat ~support/log_analyzer.prev_head)"
sudo cp -p /etc/systemd/system/log_analyzer_server.service.pre-venv /etc/systemd/system/log_analyzer_server.service
sudo systemctl daemon-reload && sudo systemctl restart log_analyzer_server
```

## 5. After the Ubuntu 24.04 upgrade

A venv is tied to the Python minor version that created it. The 3.10 venv
stops working when the upgrade replaces `/usr/bin/python3` with 3.12, so
rebuild it:

```bash
sudo apt install python3-venv        # if the upgrade did not bring python3.12-venv
cd /opt/support/tools/log_analyzer
rm -rf .venv
/usr/bin/python3 -m venv .venv
.venv/bin/pip install -r requirements-deploy.txt
.venv/bin/pip check
sudo systemctl restart log_analyzer_server
```

Then repeat the checks in step 3.

## The CLI analyzer

`log_analyzer.py` needs the same packages, so run it with the venv's Python:

```bash
/opt/support/tools/log_analyzer/.venv/bin/python /opt/support/tools/log_analyzer/log_analyzer.py --parquet_files <dir>
```

Callers that run it with `/usr/bin/python3` will fail on 24.04 with
`ModuleNotFoundError`. One example is `lincoln_diagnostics_mcp_server/src/server.py`.
`tablet_report_parser.py` uses only the standard library.
