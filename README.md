# The Arch Cobh calendars

This repository publishes `all-ports.ics`, `cobh-cruise.ics`, and `cobh-events.ics` at their existing URLs. The cruise pair is sourced from Port of Cork, with cached MarineTraffic links; the events calendar combines The Arch's sheet and InCobh's public listing. Validated cruise and event groups publish independently; a failed group retains its previous files.

## Run on the always-on Mac

Use Python 3.11 or 3.12 and an authenticated GitHub account with write access to this repository. Do not copy tokens into the repo. For HTTPS, if necessary, use `gh auth login` and `gh auth setup-git` interactively before setup (or use an already authenticated SSH remote).

```sh
cd ~
git clone https://github.com/thearchcobh/cruiseschedule.git
cd ~/cruiseschedule
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python run_local_calendars.py --check
.venv/bin/python run_local_calendars.py --install
```

If the repo is already cloned, use its existing directory and `git pull --ff-only` rather than cloning again. The installer does a real validated publish before adding the LaunchAgent. It runs every three hours, matching the existing GitHub cadence. It uses a fresh temporary Git worktree for each update, commits only calendar files, and never force-pushes. If another writer updates main during a run, a rejected push will be retried on the next scheduled invocation. Keep the existing DataHQ caffeinate agent, power and internet connected, and log in after a restart. No credentials or Supabase changes are required.

```sh
# Confirm scheduled job is loaded
launchctl print gui/$(id -u)/com.thearch.calendars
# Verify latest full or partial refresh
tail -n 40 ~/Library/Logs/DataHQ/calendar.log
# Run now (with a lock to avoid overlap)
cd ~/cruiseschedule && .venv/bin/python run_local_calendars.py
```

Only after the Mac has successfully published and its LaunchAgent is loaded, switch `Update iCal Feeds` to manual-only (remove its GitHub `schedule` and `push` triggers; keep `workflow_dispatch`). Until then GitHub's scheduled refresh is retained as a fallback. The weekly MarineTraffic mapping workflow remains on GitHub and the local job reads its latest mapping each run. GitHub Pages continues to publish the same calendar URLs.

To pause the Mac calendar job only, create `~/Library/Application Support/DataHQ/CALENDARS_PAUSED`; remove it to resume. To uninstall, use `launchctl bootout gui/$(id -u)/com.thearch.calendars` and remove `~/Library/LaunchAgents/com.thearch.calendars.plist`. For code updates to the installer/runner itself, `git pull --ff-only` in the main checkout. The generator scripts are fetched from main each run.

## Testing locally (no publishing)

```sh
.venv/bin/python -m unittest discover -s tests
```

`generate_hardened.py` returns 0 for full success, 2 if one group validated while the other was retained, and 1 if both failed. The community events feed keeps its collapse safeguard. Cruise feeds retain historical calls and reject suspect source collapses.
