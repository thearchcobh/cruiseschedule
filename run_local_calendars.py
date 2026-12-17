#!/usr/bin/env python3
"""Run and publish calendars on the Mac; prevent overlapping local jobs."""
from __future__ import annotations

import argparse
import fcntl
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
STATE = Path.home() / "Library/Application Support/DataHQ"
LOGDIR = Path.home() / "Library/Logs/DataHQ"
LABEL = "com.thearch.calendars"
FEEDS = ("all-ports.ics", "cobh-cruise.ics", "cobh-events.ics")
log = logging.getLogger("calendars")


def run(args, cwd=ROOT, timeout=120, allowed=(0,)):
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", PYTHONUNBUFFERED="1")
    result = subprocess.run(args, cwd=cwd, env=env, text=True, capture_output=True, timeout=timeout)
    if result.stdout:
        log.info("%s", result.stdout.rstrip())
    if result.stderr:
        log.info("%s", result.stderr.rstrip())
    if result.returncode not in allowed:
        raise RuntimeError(f"{args[0]} exited with code {result.returncode}")
    return result.returncode


def fetch():
    run(["git", "fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main"])


def check():
    run([sys.executable, "-c", "import requests, bs4, icalendar, pytz, dateutil"])
    fetch()
    run(["git", "push", "--dry-run", "origin", "refs/remotes/origin/main:refs/heads/main"])
    log.info("Preflight passed: dependencies and GitHub push access")


def refresh():
    fetch()
    # Generate in a disposable, detached worktree from the latest published main.
    # Never reset the user's checkout or force-push. If main changes mid-run,
    # the normal non-fast-forward rejection protects newer remote changes.
    with tempfile.TemporaryDirectory(prefix="arch-calendars-") as temp:
        worktree = Path(temp) / "worktree"
        run(["git", "worktree", "add", "--detach", str(worktree), "refs/remotes/origin/main"])
        try:
            status = run([sys.executable, "generate_hardened.py"], cwd=worktree, timeout=900, allowed=(0, 2))
            run(["git", "add", "--", *FEEDS], cwd=worktree)
            if run(["git", "diff", "--cached", "--quiet"], cwd=worktree, allowed=(0, 1)):
                run(["git", "-c", "user.name=The Arch Calendar Sync", "-c", "user.email=thearchcobh@users.noreply.github.com",
                     "commit", "-m", "Update iCal feeds (local Mac)"], cwd=worktree)
                run(["git", "push", "origin", "HEAD:refs/heads/main"], cwd=worktree)
                log.info("Validated calendar changes published to GitHub")
            else:
                log.info("No calendar changes to publish")
            if status == 2:
                log.warning("Partial success: failed calendar retained; valid group processed")
            else:
                log.info("All calendar groups validated successfully")
            return status
        finally:
            run(["git", "worktree", "remove", "--force", str(worktree)])


def install():
    if sys.platform != "darwin":
        raise RuntimeError("Run --install on the Mac")
    check()
    # Do a genuine publish before installing an unattended scheduler.
    if refresh() != 0:
        raise RuntimeError("First refresh was partial; fix the source before installation")
    agents = Path.home() / "Library/LaunchAgents"
    agents.mkdir(parents=True, exist_ok=True)
    domain = f"gui/{os.getuid()}"
    path = agents / f"{LABEL}.plist"
    job = {"Label": LABEL,
           "ProgramArguments": [sys.executable, str(Path(__file__).resolve())],
           "WorkingDirectory": str(ROOT), "StartInterval": 10800, "RunAtLoad": True,
           "EnvironmentVariables": {"PATH": os.environ.get("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")},
           "StandardOutPath": str(LOGDIR / "calendar-launchd.log"),
           "StandardErrorPath": str(LOGDIR / "calendar-launchd.log")}
    active = subprocess.run(["/bin/launchctl", "print", f"{domain}/{LABEL}"], capture_output=True)
    if active.returncode == 0:
        log.info("Calendar LaunchAgent already loaded; leaving it running")
    else:
        path.write_bytes(plistlib.dumps(job)); path.chmod(0o600)
        run(["/usr/bin/plutil", "-lint", str(path)])
        run(["/bin/launchctl", "bootstrap", domain, str(path)])
    log.info("Installed calendar sync: every three hours while the Mac is awake and logged in")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true", help="Check dependencies and GitHub access without publication")
    mode.add_argument("--install", action="store_true", help="Publish once and install the macOS LaunchAgent")
    args = parser.parse_args()
    STATE.mkdir(parents=True, exist_ok=True, mode=0o700)
    LOGDIR.mkdir(parents=True, exist_ok=True, mode=0o700)
    log.setLevel(logging.INFO)
    handler = RotatingFileHandler(LOGDIR / "calendar.log", maxBytes=2_000_000, backupCount=3)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    log.addHandler(handler); log.addHandler(logging.StreamHandler())
    with (STATE / "calendars.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            log.info("Skipped: another calendar job is active")
            return 0
        if (STATE / "CALENDARS_PAUSED").exists() and not args.check:
            log.info("Skipped: calendar job is paused")
            return 0
        try:
            if args.check:
                check()
            elif args.install:
                install()
            else:
                return refresh()
            return 0
        except Exception:
            log.exception("Calendar job failed; inspect log; next scheduled run will retry")
            return 1


if __name__ == "__main__":
    raise SystemExit(main())
