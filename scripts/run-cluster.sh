#!/usr/bin/env bash
# Launch the 3-node cluster described in cluster.json. Data and logs live under
# ./run. Ctrl-C tears the whole cluster down.
set -euo pipefail

cd "$(dirname "$0")/.."

CONFIG=${CONFIG:-cluster.json}
RUNDIR=${RUNDIR:-run}
NODES=${NODES:-"n1 n2 n3"}
MAXRAFT=${MAXRAFT:-0}

if [[ ! -x bin/raftkvd ]]; then
  echo "bin/raftkvd not found; run 'make build' first" >&2
  exit 1
fi

mkdir -p "$RUNDIR/data"
pids=()

cleanup() {
  echo
  echo "stopping cluster..."
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

for n in $NODES; do
  bin/raftkvd -id "$n" -config "$CONFIG" -data "$RUNDIR/data/$n" -maxraft "$MAXRAFT" \
    > "$RUNDIR/$n.log" 2>&1 &
  pids+=("$!")
  echo "started $n (pid $!) — log: $RUNDIR/$n.log"
done

echo
echo "cluster up. Try:"
echo "  bin/raftctl -peers http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003 status"
echo
echo "Press Ctrl-C to stop."
wait
