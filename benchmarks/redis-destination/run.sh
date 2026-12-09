#!/usr/bin/env bash
# Runs the Redis destination benchmark: every condition (appendfsync x batch
# size), several rounds, the order rotated each round so drift lands on every
# condition, one discarded warm-up run first, and an A/A control (one condition
# measured as two separate arms). Raw results go to results/<timestamp>/runs.csv;
# summarize.py turns them into medians and spreads.
#
#   ./run.sh                  # 5 rounds, 60 s windows (about 65 minutes)
#   ROUNDS=2 ./run.sh         # shorter
#
# Needs docker, benchi (go install github.com/conduitio/benchi/cmd/benchi@latest)
# and `script` (benchi wants a terminal). Do not run other work on the machine
# meanwhile: the load average is recorded next to every run so a disturbed run
# is visible, and nothing is dropped silently.
set -euo pipefail

cd "$(dirname "$0")"

ROUNDS="${ROUNDS:-5}"
STAMP="$(date +%Y%m%d_%H%M%S)"
RES="results/$STAMP"
mkdir -p "$RES" connectors out

# The connector under test, built for the Conduit image (linux, static).
GOARCH_IMG="$(docker info --format '{{.Architecture}}' | sed 's/aarch64/arm64/; s/x86_64/amd64/')"
(cd ../.. && GOOS=linux GOARCH="$GOARCH_IMG" CGO_ENABLED=0 go build -o benchmarks/redis-destination/connectors/conduit-connector-redis ./cmd/connector)

{
  echo "date: $(date -u +%FT%TZ)"
  echo "git: $(git rev-parse HEAD 2>/dev/null || echo unknown)"
  echo "host: $(uname -srm)"
  echo "cpus: $(sysctl -n hw.ncpu 2>/dev/null || nproc)"
  echo "docker: $(docker version --format '{{.Server.Version}}')"
  echo "docker cpus/mem: $(docker info --format '{{.NCPU}} / {{.MemTotal}}')"
  echo "conduit image: $(grep 'image:' tools/compose-conduit.yml | head -1)"
  echo "redis image: $(grep 'image:' infra/compose-redis.yml | head -1)"
  echo "benchi: $(benchi -v 2>&1 | head -1)"
} > "$RES/environment.txt"

# fsync batch_size batch_delay label
CONDITIONS=(
  "everysec 0 0s everysec-default"
  "everysec 1000 100ms everysec-1000"
  "everysec 10000 100ms everysec-10000"
  "everysec 50000 100ms everysec-50000"
  "always 0 0s always-default"
  "always 1000 100ms always-1000"
  "always 10000 100ms always-10000"
  "always 50000 100ms always-50000"
  # A/A control: the same condition as always-10000, a separate arm.
  "always 10000 100ms always-10000-aa"
)

echo "round,label,fsync,batch_size,batch_delay,xlen_a,xlen_b,rate_per_s,waitaof_calls,xadd_calls,load_before,load_after" > "$RES/runs.csv"

run_one() { # round fsync size delay label
  local round="$1" fsync="$2" size="$3" delay="$4" label="$5"
  rm -rf out; mkdir -p out
  local load_before; load_before="$(uptime | sed 's/.*load averages*: //; s/,//g' | awk '{print $1}')"
  FSYNC="$fsync" BATCH_SIZE="$size" BATCH_DELAY="$delay" OUT_DIR="$PWD/out" \
    script -q /dev/null benchi -config bench.yml -out "$RES/raw_${round}_${label}" > "$RES/raw_${round}_${label}.out" 2>&1 || true
  local load_after; load_after="$(uptime | sed 's/.*load averages*: //; s/,//g' | awk '{print $1}')"
  local a b w x
  a="$(cat out/xlen_a 2>/dev/null || echo NA)"; b="$(cat out/xlen_b 2>/dev/null || echo NA)"
  w="$(sed -n 's/^cmdstat_waitaof:calls=\([0-9]*\),.*/\1/p' out/commandstats 2>/dev/null || true)"
  x="$(sed -n 's/^cmdstat_xadd:calls=\([0-9]*\),.*/\1/p' out/commandstats 2>/dev/null || true)"
  local rate="NA"
  if [[ "$a" != NA && "$b" != NA ]]; then rate="$(( (b - a) / 40 ))"; fi
  echo "$round,$label,$fsync,$size,$delay,$a,$b,$rate,${w:-0},${x:-0},$load_before,$load_after" | tee -a "$RES/runs.csv"
}

echo "warm-up (discarded)"
run_one 0 always 10000 100ms warmup > /dev/null

n=${#CONDITIONS[@]}
for round in $(seq 1 "$ROUNDS"); do
  for i in $(seq 0 $((n - 1))); do
    idx=$(( (i + round - 1) % n ))
    # shellcheck disable=SC2086
    run_one "$round" ${CONDITIONS[$idx]}
  done
done

python3 summarize.py "$RES/runs.csv" | tee "$RES/summary.md"
echo "results in $RES"
