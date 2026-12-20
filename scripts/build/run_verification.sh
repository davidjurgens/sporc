#!/bin/bash
# Verify the sporc client against a built release.
#
# Runs the test suite, then the API audit against the tutorial subset and the
# full corpus, then clears the caches the client leaves inside the release
# tree. Paths come from the build config, never from this file.
#
#   cd /home/jurgens/projects/sporc
#   setsid nohup bash scripts/build/run_verification.sh > "$BUILD/verification.log" 2>&1 &
#
# setsid detaches it, so it survives the terminal or agent session ending.
# Point it at another build with --config PATH or $SPORC_BUILD_CONFIG; the log
# names the config it used.

set -u
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)

# Read the paths from the config rather than repeating them.
eval "$(SPORC_BUILD_SCRIPTS="$HERE" python3 - "$@" <<'PYEOF'
import os
import sys

sys.path.insert(0, os.environ["SPORC_BUILD_SCRIPTS"])
from buildconfig import config_path, load

argv = sys.argv[1:]
explicit = argv[argv.index("--config") + 1] if "--config" in argv else None
cfg = load(explicit)
print(f"BUILD={cfg.build}")
print(f"RELEASE={cfg.release}")
print(f"CONFIG={config_path(explicit)}")
PYEOF
)"

if [ -z "${BUILD:-}" ] || [ -z "${RELEASE:-}" ]; then
    echo "could not read the build config; aborting" >&2
    exit 1
fi

export MALLET_PATH=${MALLET_PATH:-/shared/0/resources/mallet/mallet-2.0.8/bin/mallet}
cd "$REPO" || exit 1
stamp() { date '+%Y-%m-%d %H:%M:%S'; }

run() {   # run <name> <logfile> <cmd...>
    local name=$1 log=$2; shift 2
    echo "STEP  $(stamp)  $name -> $log"
    "$@" > "$log" 2>&1
    local rc=$?
    echo "RESULT $(stamp)  $name exit=$rc"
    return $rc
}

echo "STEP  $(stamp)  verification start (pid $$)  config=$CONFIG"

run "pytest"       "$BUILD/pytest.log"       python3 -m pytest -q
# The audits point the client's caches at the build directory, so it does not
# write them into the release tree. pytest runs without the override, because
# some tests check where the caches land by default.
CACHE="$BUILD/client-cache"
run "audit:subset" "$BUILD/audit_subset.log" env SPORC_CACHE_DIR="$CACHE" \
    python3 -u scripts/audit_api.py --data-dir subsets/tutorial
run "audit:full"   "$BUILD/audit_full.log"   env SPORC_CACHE_DIR="$CACHE" \
    python3 -u scripts/audit_api.py --data-dir "$RELEASE" --search

# Older clients, or a run without the override, write caches into whatever
# metadata directory they read, where they are several hundred MB of derived
# files that must not be published. Remove any that are there.
echo "STEP  $(stamp)  removing client caches from the release tree"
# Their names all begin with "_", which no release file does (write_manifest.py
# skips such files for the same reason).
find "$RELEASE/metadata" -maxdepth 1 -type f -name '_*' -print -delete

echo "STEP  $(stamp)  verification done"
