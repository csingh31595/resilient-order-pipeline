#!/usr/bin/env bash
#
# Compares the eventIds the load generator published with the successful
# confirmation calls WireMock (the partner) actually received. Fails on
# any event that was never confirmed (loss) or confirmed twice (duplicate).
# The partner's own record is used because app counters reset on restart.
#
# Usage: ./chaos/verify-exactly-once.sh [timeout_seconds]
set -euo pipefail

PUBLISHED_LOG="${PUBLISHED_LOG:-chaos/.published-events}" \
TIMEOUT="${1:-180}" python3 -I - <<'PY'
import collections, json, os, sys, time, urllib.request

with open(os.environ["PUBLISHED_LOG"]) as f:
    published = set(f.read().split())
if not published:
    sys.exit("  FAIL: nothing was published, so there is nothing to verify.")

def confirmed():
    with urllib.request.urlopen("http://localhost:8089/__admin/requests", timeout=30) as r:
        entries = json.load(r)["requests"]
    counts = collections.Counter()
    for e in entries:
        status = e.get("response", {}).get("status") or e["responseDefinition"]["status"]
        if status == 200:
            event_id = json.loads(e["request"]["body"])["eventId"]
            if event_id in published:
                counts[event_id] += 1
    return counts

deadline = time.time() + int(os.environ["TIMEOUT"])
counts = confirmed()
while len(counts) < len(published) and time.time() < deadline:
    time.sleep(5)
    counts = confirmed()
time.sleep(5)  # allow late duplicates to show up
counts = confirmed()

missing = len(published) - len(counts)
duplicates = sum(1 for n in counts.values() if n > 1)
print(f"  published={len(published)} confirmed={len(counts)} missing={missing} duplicated={duplicates}")
if missing or duplicates:
    sys.exit("  FAIL: investigate before recording a pass.")
print("  PASS: every published event was confirmed exactly once.")
PY
