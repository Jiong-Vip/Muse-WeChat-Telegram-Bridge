#!/usr/bin/env bash
# WeChat bridge watchdog (resident-poller version).
# The resident poller (ilink.py poll --daemon) holds the getupdates
# long-poll continuously; this hook no longer polls itself. Each round:
#   1. make sure the poller is alive (pid + fresh heartbeat); restart it
#      if it died (never restart a token-expired poller, unless the user
#      re-logged in or an hour has passed for a re-probe)
#   2. recover a stale processing file (and clear the wake hash so the
#      recovered batch can wake again)
#   3. handle a non-empty pending queue: drain, light typing, wake a
#      worker unless one is already on it — and force a re-wake when a
#      batch has sat unclaimed for >60s (the old hash dedup could leave
#      a failed wake stuck forever)
# Token-expiry and poll-failure alerts are throttled (first report at
# once, repeats hourly); a recovery wakes once when a reported problem
# clears.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

BRIDGE="$HOME/workspace/wechat-ilink"
PENDING="$BRIDGE/data/pending.jsonl"
PROC="$BRIDGE/data/processing.jsonl"
POLLER_PID="$BRIDGE/data/poller.pid"
POLLER_HB="$BRIDGE/data/poller.heartbeat.json"
POLLER_STATUS="$BRIDGE/data/poller.status.json"
POLLER_LOCK="$BRIDGE/data/poller.lock"
POLLER_LOG="$BRIDGE/data/poller.log"
CREDS="$BRIDGE/data/credentials.json"
STATE_DIR="$HOME/hooks/state"
STATE_FILE="$STATE_DIR/wechat-pending.hash"
HEARTBEAT="$STATE_DIR/wechat-pending.heartbeat"
WARM="$STATE_DIR/wechat-warm.json"
ALERT="$STATE_DIR/wechat-alert.json"
RESTARTS="$STATE_DIR/wechat-poller-restarts.json"
DRY=${HATCH_HOOK_DRY_RUN:-0}
NOW=$(date +%s)
# Whitelist lives in config.json (setup rewrites it on every login) — never
# hard-code sender ids here; sender_allowed() reads them live.
sender_allowed() {
  jq -r --arg s "$1" '(.allow_from // []) | index($s) != null' "$BRIDGE/config.json" 2>/dev/null | grep -qx true
}

mkdir -p "$STATE_DIR"

exec 9>"$STATE_DIR/wechat-pending.lock"
if ! flock -n 9; then
  # Report a decision even on lock contention: exiting silently is
  # recorded as a failed round (audit #16).
  silent "hook lock busy, another round is running" '{}'
  exit 0
fi
touch "$HEARTBEAT"

poller_lock_held() {
  # True (0) when the poller's single-instance lock is currently held:
  # the poller process is alive, even if its heartbeat is stale. A
  # subshell takes fd 9 on the lock file and tries a non-blocking flock.
  ( flock -n 9 || exit 0; exit 1 ) 9>"$POLLER_LOCK" 2>/dev/null
}

poller_status() { jq -r '.state // ""' "$POLLER_STATUS" 2>/dev/null || echo ""; }
poller_status_ts() {
  # .ts is a float (time.time()); floor it — the integer-only check below
  # would reject "1796790061.99" and the $(( )) math cannot use floats.
  local ts
  ts=$(jq -r '(.ts // 0) | floor' "$POLLER_STATUS" 2>/dev/null || echo 0)
  case "$ts" in ''|*[!0-9]*) echo 0 ;; *) echo "$ts" ;; esac
}

poller_alive() {
  [ -f "$POLLER_PID" ] || return 1
  local pid hb
  pid=$(cat "$POLLER_PID" 2>/dev/null || echo 0)
  case "$pid" in ''|*[!0-9]*) return 1 ;; esac
  kill -0 "$pid" 2>/dev/null || return 1
  [ -f "$POLLER_HB" ] || return 1
  hb=$(jq -r '(.ts // 0) | floor' "$POLLER_HB" 2>/dev/null || echo 0)
  case "$hb" in ''|*[!0-9]*) return 1 ;; esac
  [ $((NOW - hb)) -le 60 ]
}

# Restart burst guard: at most 5 restarts per 10 minutes; beyond that the
# poller is crashing on something a restart cannot fix, so stop churning
# and let the poll_failing alert tell the user instead.
restart_allowed() {
  local count win
  count=$(jq -r '.count // 0' "$RESTARTS" 2>/dev/null || echo 0)
  win=$(jq -r '.window_start // 0' "$RESTARTS" 2>/dev/null || echo 0)
  case "$count" in ''|*[!0-9]*) count=0 ;; esac
  case "$win" in ''|*[!0-9]*) win=0 ;; esac
  if [ $((NOW - win)) -gt 600 ]; then count=0; win=$NOW; fi
  if [ "$count" -ge 5 ]; then return 1; fi
  jq -n --argjson c $((count + 1)) --argjson w "$win" \
    '{count: $c, window_start: $w}' > "$RESTARTS.tmp.$$" 2>/dev/null \
    && mv "$RESTARTS.tmp.$$" "$RESTARTS" 2>/dev/null || true
  return 0
}

start_poller() {
  # Close fd 9 in the child: it is this script's hook lock. Without 9>&-
  # the daemon would inherit the exclusive flock and every later hook
  # round would fail to take the lock (and exit without a decision).
  setsid nohup python3 "$BRIDGE/ilink.py" poll --daemon >> "$POLLER_LOG" 2>&1 < /dev/null 9>&- &
  local launcher_pid=$!
  log "started resident poller (launcher pid $launcher_pid)"
  # Verify the new process actually came up (audit #7): a fire-and-forget
  # start that silently exits (e.g. lock contention) used to be logged
  # as a success. A failed start is retried by the next round.
  sleep 2
  if poller_alive; then
    log "resident poller verified alive (pid $(cat "$POLLER_PID" 2>/dev/null || echo ?))"
  else
    log "WARNING: resident poller did not come up within 2s (launcher pid $launcher_pid); next round will retry"
  fi
}

if [ "$DRY" = "1" ]; then
  if poller_alive; then
    silent "dry-run: resident poller alive" '{}'
  elif [ "$(poller_status)" = "token_expired" ]; then
    silent "dry-run: poller token expired" '{}'
  elif [ -s "$PENDING" ]; then
    silent "dry-run: pending non-empty, would wake" '{}'
  else
    silent "dry-run: would start resident poller" '{}'
  fi
  exit 0
fi

warm_alive() {
  [ -f "$WARM" ] || return 1
  local hb until_n
  hb=$(jq -r '.heartbeat // 0' "$WARM" 2>/dev/null || echo 0)
  until_n=$(jq -r '.until // 0' "$WARM" 2>/dev/null || echo 0)
  case "$hb" in ''|*[!0-9]*) return 1 ;; esac
  case "$until_n" in ''|*[!0-9]*) return 1 ;; esac
  [ $((NOW - hb)) -le 45 ] && [ "$until_n" -gt "$NOW" ]
}

alert_get() { jq -r ".$1 // 0" "$ALERT" 2>/dev/null || echo 0; }
alert_set() {
  local tmp="$ALERT.tmp.$$"
  if [ -f "$ALERT" ]; then
    jq --argjson v "$2" ".$1 = \$v" "$ALERT" > "$tmp" 2>/dev/null || echo '{}' > "$tmp"
  else
    jq -n --argjson v "$2" "{\"$1\": \$v}" > "$tmp" 2>/dev/null || echo '{}' > "$tmp"
  fi
  mv "$tmp" "$ALERT" 2>/dev/null || true
}

# Handle a non-empty pending file: drain outbox, light typing, then wake
# unless a worker is already on it (fresh processing / warm worker) or this
# exact batch was already woken (hash dedup). A batch that has sat
# unclaimed for >60s is force re-woken: a failed wake must not leave it
# stuck until the next message arrives.
handle_pending() {
  local count hash sender first_ts first_epoch
  [ -s "$PENDING" ] || { silent "no pending WeChat messages" '{}'; return 0; }
  count=$(wc -l < "$PENDING" | tr -d ' ')
  [ "$count" -gt 0 ] || { silent "no pending WeChat messages" '{}'; return 0; }
  # Bound the drain: without a timeout a multi-row send could hold the
  # hook lock so long the next round fails to take it (audit #16).
  timeout 60 python3 "$BRIDGE/ilink.py" drain-outbox >/dev/null 2>&1 || true
  sender=$(head -1 "$PENDING" | jq -r '.from_user_id // empty' 2>/dev/null || true)
  if sender_allowed "$sender"; then
    python3 "$BRIDGE/ilink.py" typing --to "$sender" start >/dev/null 2>&1 || true
  fi
  if [ -f "$PROC" ]; then
    silent "worker already processing a batch" '{}'
    return 0
  fi
  if warm_alive; then
    silent "warm worker on duty" '{}'
    return 0
  fi
  hash=$(sha256sum "$PENDING" | awk '{print $1}')
  first_ts=$(head -1 "$PENDING" | jq -r '.ts // empty' 2>/dev/null || true)
  first_epoch=$(date -d "$first_ts" +%s 2>/dev/null || echo 0)
  case "$first_epoch" in ''|*[!0-9]*) first_epoch=0 ;; esac
  if [ "$first_epoch" -gt 0 ] && [ $((NOW - first_epoch)) -gt 60 ]; then
    printf '%s' "$hash" > "$STATE_FILE"
    wake "pending unclaimed over 60s, force re-wake" "{\"pending_count\": $count}"
    return 0
  fi
  if [ -f "$STATE_FILE" ] && [ "$(cat "$STATE_FILE")" = "$hash" ]; then
    silent "pending content unchanged, already woken" "{\"pending_count\": $count}"
    return 0
  fi
  printf '%s' "$hash" > "$STATE_FILE"
  wake "new WeChat message(s) in pending queue" "{\"pending_count\": $count}"
}

# Stale processing recovery (audit #1). The old code only recovered when
# pending was EMPTY, while handle_pending returns early whenever PROC
# exists — a dead worker plus any new message deadlocked the channel
# forever. Now: recover whenever the batch is stale (>10 min by ctime;
# mtime is the message's original time, so -mmin would misjudge a
# just-claimed batch), APPEND (never mv — mv would overwrite a non-empty
# pending file), and only when no warm worker is on duty. Clear the wake
# hash too, or the hash dedup would refuse to wake the recovered batch.
if [ -f "$PROC" ] && [ -n "$(find "$PROC" -cmin +10 2>/dev/null || true)" ] && ! warm_alive; then
  cat "$PROC" >> "$PENDING"
  rm -f "$PROC" "$STATE_FILE"
  log "recovered stale processing file to pending (appended)"
fi

# Supervise the resident poller. A token-expired poller is never restarted
# (the token is dead); a fresh login is detected via the credentials file
# being newer than the poller status, and an hourly re-probe covers the
# case where the status file itself is stale.
POLLER_OK=0
STATUS=$(poller_status)
if poller_alive; then
  POLLER_OK=1
elif poller_lock_held; then
  # The pid/heartbeat say dead, but the poller still holds its lock: it
  # is alive and just slow (a long drain or typing refresh can stall the
  # heartbeat past the 60s threshold). Restarting now would fail AND burn
  # a burst slot (audit #7) — leave it alone and let the next round judge.
  log "poller lock held (alive but slow); not restarting"
elif [ "$STATUS" = "token_expired" ] && { [ "$CREDS" -nt "$POLLER_STATUS" ] || [ $((NOW - $(poller_status_ts))) -ge 3600 ]; }; then
  log "token expired but credentials renewed (or re-probe due); restarting poller"
  if restart_allowed; then rm -f "$POLLER_STATUS"; STATUS=""; start_poller; fi
elif [ "$STATUS" = "token_expired" ]; then
  : # dead token: alert below, no restart
elif restart_allowed; then
  log "resident poller not alive; starting it"
  start_poller
else
  log "resident poller restart burst guard active; not restarting"
fi

# A dead token cannot answer anything: report it (throttled) and stop.
if [ "$STATUS" = "token_expired" ]; then
  EXP_SINCE=$(alert_get exp_since); EXP_LAST=$(alert_get exp_last)
  case "$EXP_SINCE" in ''|*[!0-9]*) EXP_SINCE=0 ;; esac
  case "$EXP_LAST" in ''|*[!0-9]*) EXP_LAST=0 ;; esac
  if [ "$EXP_SINCE" -eq 0 ]; then
    alert_set exp_since "$NOW"; alert_set exp_last "$NOW"
    wake "token_expired" '{}'
  elif [ $((NOW - EXP_LAST)) -ge 3600 ]; then
    alert_set exp_last "$NOW"
    wake "token_expired" "{\"repeat\":true,\"hours\":$(( (NOW - EXP_SINCE) / 3600 ))}"
  else
    silent "token expired, repeat alert throttled" '{}'
  fi
  exit 0
fi

if [ -s "$PENDING" ]; then
  handle_pending
  exit 0
fi

# No pending: poll-failure alert when the poller is down and restarts are
# exhausted, then recovery when a reported problem clears.
if [ "$POLLER_OK" -eq 0 ]; then
  ERR_SINCE=$(alert_get err_since); ERR_LAST=$(alert_get err_last)
  case "$ERR_SINCE" in ''|*[!0-9]*) ERR_SINCE=0 ;; esac
  case "$ERR_LAST" in ''|*[!0-9]*) ERR_LAST=0 ;; esac
  if [ "$ERR_SINCE" -eq 0 ]; then alert_set err_since "$NOW"; ERR_SINCE=$NOW; fi
  if [ $((NOW - ERR_SINCE)) -ge 600 ] && { [ "$ERR_LAST" -eq 0 ] || [ $((NOW - ERR_LAST)) -ge 3600 ]; }; then
    alert_set err_last "$NOW"
    wake "poll_failing" "{\"minutes\":$(( (NOW - ERR_SINCE) / 60 ))}"
  else
    silent "poller down, restart attempted or throttled" '{}'
  fi
  exit 0
fi

# Poller healthy: clear any reported problem, waking once if one clears.
# Clear err_since even when no alert was sent yet (err_last == 0): otherwise
# a stale err_since from a brief failure burst inflates the next alert's
# minutes (e.g. a 1320-minute false alarm after one short failure).
EXP_SINCE=$(alert_get exp_since); ERR_LAST=$(alert_get err_last)
ERR_SINCE=$(alert_get err_since)
RECOVERED=""
if [ "$EXP_SINCE" != "0" ] && [ -n "$EXP_SINCE" ]; then
  RECOVERED="{\"kind\":\"token\",\"minutes\":$(( (NOW - EXP_SINCE) / 60 ))}"
  alert_set exp_since 0; alert_set exp_last 0
elif [ "$ERR_SINCE" != "0" ] && [ -n "$ERR_SINCE" ]; then
  if [ "$ERR_LAST" != "0" ] && [ -n "$ERR_LAST" ]; then
    RECOVERED="{\"kind\":\"poll_error\",\"minutes\":$(( (NOW - ERR_SINCE) / 60 ))}"
  fi
  alert_set err_since 0; alert_set err_last 0
fi

if [ -n "$RECOVERED" ]; then
  wake "recovered" "$RECOVERED"
else
  silent "no new messages" '{}'
fi
