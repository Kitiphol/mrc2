# Shared helpers for the scripts (sourced, not run).

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BIN:-$ROOT/target/release}"
RUN="${RUN:-$ROOT/run}"
mkdir -p "$RUN"

# Build once if a binary is missing.
ensure_built() {
  for b in mrc-node mrc-router mrc-coordinator cluster-ctl; do
    if [ ! -x "$BIN/$b" ]; then
      (cd "$ROOT" && cargo build --release -q) >&2
      return
    fi
  done
}

# Is something listening on HOST:PORT?
listening() {
  (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null
}

# Wait up to 10 s for HOST:PORT to accept connections.
#
# Pass the pid of the process we just started whenever there is one. Without
# it, a leftover process from an earlier run that still holds the port looks
# exactly like success: ours exits with "Address already in use", the port is
# open, and the cluster silently ends up talking to the old process. That
# really happened, and it produced a checker run full of violations.
wait_port() { # host port [pid]
  local host="$1" port="$2" pid="${3:-}" i
  for i in $(seq 1 200); do
    if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
      echo "the process started for $host:$port exited at once; see $RUN/*.log" >&2
      return 1
    fi
    listening "$host" "$port" && return 0
    sleep 0.05
  done
  echo "nothing is listening on $host:$port (see the logs in $RUN)" >&2
  return 1
}

# True if PID is still one of our processes, optionally matching NAME.
#
# A pid file can outlive its process, and the number is then handed to
# something unrelated: pid_max is only 32768 on many machines, and a checker
# run that starts and stops nodes churns through pids fast. Killing a pid
# from a stale file has killed a coordinator here. So every signal we send is
# gated on this check.
is_ours() { # pid [name]
  local pid="$1" want="${2:-}" comm
  comm=$(ps -o comm= -p "$pid" 2>/dev/null | tr -d ' []') || return 1
  # Linux prints the basename here; macOS prints the full path. Keep only
  # the last component, or this check fails for everything on a Mac -- which
  # it did, and stop-cluster.sh then skipped every kill and still said
  # "stopped".
  comm=${comm##*/}
  case "$comm" in
    mrc-node | mrc-router | mrc-coordinator) ;;
    *) return 1 ;;
  esac
  [ -z "$want" ] || [ "$comm" = "$want" ]
}

# Pids of our processes with the given name, this user's only.
ours_named() { # name
  command -v pgrep >/dev/null || return 0
  pgrep -x -u "$(id -u)" "$1" 2>/dev/null || true
}

# Wait for a pid to exit, escalating to SIGKILL. Returns 1 if it survives.
wait_gone() { # pid
  local pid="$1" i
  for i in $(seq 1 100); do
    is_ours "$pid" || return 0
    sleep 0.05
  done
  is_ours "$pid" && kill -9 "$pid" 2>/dev/null
  for i in $(seq 1 60); do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.05
  done
  return 1
}

# Fail unless every port given is free, naming the one that is not.
require_free() { # host port...
  local host="$1" port
  shift
  for port in "$@"; do
    if listening "$host" "$port"; then
      echo "something is already listening on $host:$port; run scripts/stop-cluster.sh first" >&2
      return 1
    fi
  done
}

# Send raw RESP bytes to a port and print the reply lines, carriage returns
# stripped and newlines turned into spaces. Uses bash's own /dev/tcp rather
# than nc and timeout: macOS ships no timeout at all, and its nc has no -q,
# so the GNU spelling of this probe fails there with an empty reply.
raw_talk() { # host port payload-with-\r\n-escapes
  local host="$1" port="$2" payload="$3" line out=""
  { exec 3<>"/dev/tcp/$host/$port"; } 2>/dev/null || { echo "(cannot connect)"; return 1; }
  printf '%b' "$payload" >&3
  # The server keeps the connection open, so stop on a quiet second.
  while IFS= read -r -t 1 line <&3; do out="$out${line%$'\r'} "; done
  exec 3<&- 3>&-
  printf '%s' "${out% }"
}
