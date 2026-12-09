#!/usr/bin/env bash
# Wait up to $1 seconds for a new message in this channel's pending queue.
# Refreshes this channel's warm marker every 5s. Prints PENDING and exits
# as soon as pending is non-empty; prints TIMEOUT after the full window.
# Used by the hook worker's warm wait: one blocking call instead of a
# tool call every 5s. Lives in the bridge dir (not /tmp) so VM restarts
# don't wipe it.
# Env: WARM_UNTIL (unix seconds) — the warm-shift deadline written into
# the marker; defaults to now + 300.
set -u
DURATION="${1:-600}"
# Reject a non-numeric duration instead of dying inside $(( )) (audit #13).
case "$DURATION" in ''|*[!0-9]*) echo "wait-pending: bad duration '$DURATION'" >&2; exit 1 ;; esac
END=$(( $(date +%s) + DURATION ))
STATE=$HOME/hooks/state
PENDING=$HOME/workspace/telegram-bridge/data/pending.jsonl
MARKER=$STATE/telegram-warm.json
mkdir -p "$STATE"
UNTIL="${WARM_UNTIL:-$(( $(date +%s) + 300 ))}"
while [ "$(date +%s)" -lt "$END" ]; do
  NOW=$(date +%s)
  printf '{"heartbeat": %s, "until": %s}' "$NOW" "$UNTIL" > "$MARKER.tmp.$$" \
    && mv "$MARKER.tmp.$$" "$MARKER"
  if [ -s "$PENDING" ]; then echo "PENDING"; exit 0; fi
  sleep 5
done
echo "TIMEOUT"
