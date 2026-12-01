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
wait_port() {
  local i
  for i in $(seq 1 200); do
    listening "$1" "$2" && return 0
    sleep 0.05
  done
  echo "nothing is listening on $1:$2 (see the logs in $RUN)" >&2
  return 1
}
