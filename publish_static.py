#!/usr/bin/env python3
"""
publish_static.py -- rebuild the static dashboard and push it to GitHub Pages.

    python publish_static.py                 # build, commit, push
    python publish_static.py --no-push       # build + commit only

The site is its own public repo (cramik/es-track, served at
https://cramik.github.io/es-track/), checked out next to this one at
../es-track. This repo stays private: only the two built pages go public.
Rerun after any change to futures_tracker.py, dashboard.py or
static_engine.js, when the Eightcap row goes blank (its socket tokens
rotated), and each January (the YTD base is baked in at build time).
"""
import argparse
import os
import subprocess
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
SITE = os.path.normpath(os.path.join(HERE, "..", "es-track"))


def git(*args):
    return subprocess.run(["git", "-C", SITE, *args], check=True,
                          capture_output=True, text=True).stdout


def main():
    global SITE
    ap = argparse.ArgumentParser()
    ap.add_argument("--site", default=SITE)
    ap.add_argument("--no-push", action="store_true")
    args, build_args = ap.parse_known_args()
    SITE = args.site
    if not os.path.isdir(os.path.join(SITE, ".git")):
        sys.exit(f"{SITE} is not a git checkout -- clone cramik/es-track there first")

    subprocess.run([sys.executable, os.path.join(HERE, "build_static.py"),
                    "--out", SITE, *build_args], check=True)
    open(os.path.join(SITE, ".nojekyll"), "a").close()

    git("add", "index.html", "overlay.html", ".nojekyll")
    if not git("status", "--porcelain"):
        print("site unchanged, nothing to publish")
        return
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    git("commit", "-m", f"Rebuild static dashboard ({stamp})")
    if args.no_push:
        print("committed, not pushed")
        return
    git("push")
    print("pushed -> https://cramik.github.io/es-track/ (Pages takes ~1 min)")


if __name__ == "__main__":
    main()
