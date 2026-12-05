#!/usr/bin/env bash
# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
#
# One measurement of item-write throughput: a fresh PostgreSQL (Docker), a
# fresh ExtendDB from the given binary, then the load generator in ./load for
# each table kind and operation.
#
#   run.sh <extenddb-binary> <label> [cache-ttl-ms]
#
# With cache-ttl-ms, storage.postgres.write_path_index_cache_ttl_ms is set to
# it; without, the setting is left out, so the binary may be one that does not
# know it.
#
# Environment:
#   BENCH_DIR   where results/<label>/ is written and where out/write-load is
#               (default: ./bench-out next to this script)
#   LEVELS      concurrency levels (default 1,8,32)
#   DUR         time per level (default 10s)
#   TABLES      table kinds (default "plain gsi")
#   OPS         operations (default "put put-new")
#   DELAY_MS    index_propagation_delay_ms (default 0: indexes written in the
#               item's transaction; the server's own default is 10)
#   PG_IMAGE    PostgreSQL image (default postgres:16-alpine)
#
# PostgreSQL runs with fsync off, so the numbers say how much work a write is,
# not how fast a durable deployment is. Needs docker, python3, and go (to build
# the load generator the first time).
set -euo pipefail
bin=$(readlink -f "$1"); label=$2; ttl=${3:-}
here=$(cd "$(dirname "$0")" && pwd)
B=${BENCH_DIR:-$here/bench-out}
LEVELS=${LEVELS:-1,8,32}; DUR=${DUR:-10s}
TABLES=${TABLES:-plain gsi}; OPS=${OPS:-put put-new}
DELAY_MS=${DELAY_MS:-0}; PG_IMAGE=${PG_IMAGE:-postgres:16-alpine}
PGPORT=35432; PORT=28443
ADMIN_PW='benchAdminLocalDev1!'
AK=AKIABENCHLOCALTESTID; SK=benchLocalTestSecretAccessKey0123456789A

mkdir -p "$B/out"
if [ ! -x "$B/out/write-load" ]; then
  (cd "$here/load" && go build -o "$B/out/write-load" .)
fi
out=$B/results/$label; rm -rf "$out"; mkdir -p "$out/home"
C=$out/home/extenddb.toml
x() { HOME=$out/home EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=$ADMIN_PW "$bin" "$@"; }
samplers=()
cleanup() {
  kill "${samplers[@]}" 2>/dev/null || true
  x stop --config "$C" >/dev/null 2>&1 || true
  docker rm -f wpic-bench-pg >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker rm -f wpic-bench-pg >/dev/null 2>&1 || true
docker run -d --name wpic-bench-pg --shm-size 2g -p 127.0.0.1:$PGPORT:5432 \
  -e POSTGRES_PASSWORD=pg -e POSTGRES_INITDB_ARGS=--no-sync "$PG_IMAGE" \
  postgres -c max_connections=400 -c fsync=off -c synchronous_commit=off -c full_page_writes=off \
  -c checkpoint_timeout=1h -c max_wal_size=2GB -c shared_buffers=2GB -c effective_cache_size=6GB \
  -c work_mem=64MB -c maintenance_work_mem=512MB -c wal_buffers=64MB \
  -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track=all >/dev/null
for _ in $(seq 1 60); do
  docker exec wpic-bench-pg pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && break; sleep 1
done
sleep 2
psql() { docker exec wpic-bench-pg psql -U postgres -d postgres -qAt "$@"; }

x init --pg-host 127.0.0.1 --pg-port $PGPORT --pg-user postgres --pg-pass pg \
  --extenddb-user extenddb_app --extenddb-pass extenddbAppLocalDev1 \
  --bind-addr 127.0.0.1 --config "$C" --overwrite >"$out/init.log" 2>&1
python3 - "$C" $PORT "$ttl" <<'P'
import sys
p, port, ttl = sys.argv[1], sys.argv[2], sys.argv[3]
s = open(p).read()
s = s.replace('[server]\n', '[server]\nport = ' + port + '\n', 1)
extra = 'pool_size = 20\ncatalog_pool_size = 20\n'
if ttl:
    extra += 'write_path_index_cache_ttl_ms = ' + ttl + '\n'
assert '[storage.postgres]\n' in s
s = s.replace('[storage.postgres]\n', '[storage.postgres]\n' + extra, 1)
open(p, 'w').write(s)
P
x serve --config "$C" >"$out/serve.log" 2>&1
for _ in $(seq 1 60); do (echo > /dev/tcp/127.0.0.1/$PORT) 2>/dev/null && break; sleep 1; done
for kv in control_plane_delay_seconds=0 index_propagation_delay_ms=$DELAY_MS \
          throttling_enabled=false allow_credential_import=true; do
  x settings --config "$C" set "${kv%%=*}" "${kv##*=}" >>"$out/setup.log" 2>&1
done
m() { x manage --config "$C" --user admin --password "$ADMIN_PW" "$@" >>"$out/setup.log" 2>&1; }
m create-account --account-id 000000000000 --account-name bench
m create-user --account-id 000000000000 --user-name svc --user-password 'benchSvcLocalDev1!'
m put-user-policy --account-id 000000000000 --user-name svc --policy-name FullAccess \
  --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:*","Resource":"*"}]}'
m import-access-key --account-id 000000000000 --user-name svc --access-key-id $AK \
  --secret-access-key $SK --yes

pid=$(pgrep -f "^$bin .*$C" | head -1 || true)
[ -n "$pid" ] || pid=$(pgrep -f "$C" | head -1)
echo "label $label binary $bin ttl '${ttl:-unset}' pid $pid delay_ms $DELAY_MS" >"$out/meta.txt"
grep -h "write-path index cache" "$out/serve.log" "$out"/home/.extenddb/*.log 2>/dev/null >>"$out/meta.txt" || true
( while kill -0 "$pid" 2>/dev/null; do
    echo "$(date +%s.%N) $(awk '{print $14+$15}' /proc/$pid/stat)"; sleep 0.1; done ) >"$out/cpu.txt" &
samplers+=($!)
pgcg=/sys/fs/cgroup$(cut -d: -f3 /proc/"$(docker inspect -f '{{.State.Pid}}' wpic-bench-pg)"/cgroup)
( while kill -0 "$pid" 2>/dev/null; do
    echo "$(date +%s.%N) $(awk '/^usage_usec/{print $2}' "$pgcg/cpu.stat")"; sleep 0.1; done ) >"$out/pgcpu.txt" &
samplers+=($!)
psql -c 'CREATE EXTENSION IF NOT EXISTS pg_stat_statements' >/dev/null

for table in $TABLES; do for op in $OPS; do
  run=$table-$op
  : >"$out/stmts-$run.txt"
  # One invocation per level, so the statement counts belong to one level.
  for level in ${LEVELS//,/ }; do
    psql -c 'SELECT pg_stat_statements_reset()' >/dev/null
    "$B/out/write-load" -endpoint https://127.0.0.1:$PORT -ca "$out/home/.extenddb/tls/cert.pem" \
      -access-key $AK -secret-key $SK -levels "$level" -duration "$DUR" -op "$op" -table "$table" 2>&1 |
      while IFS= read -r l; do echo "$(date +%s.%N) $l"; done >>"$out/load-$run.txt"
    if ! grep -qE "^[0-9.]+ +$level +[0-9]" "$out/load-$run.txt"; then
      echo "the load generator produced no result for $run at $level:" >&2
      tail -3 "$out/load-$run.txt" >&2
      exit 1
    fi
    # Statements against the catalog and the data databases alike: both are in
    # this one server. COMMIT and BEGIN are left out of the per-write count.
    psql -F' ' -c "SELECT $level, COALESCE(sum(calls),0),
        COALESCE(sum(calls) FILTER (WHERE query ILIKE '%FROM indexes i JOIN tables%'
                                       OR query ILIKE '%FROM vector_indexes WHERE table_id%'),0)
      FROM pg_stat_statements
      WHERE query NOT ILIKE 'BEGIN%' AND query NOT ILIKE 'COMMIT%' AND query NOT ILIKE '%pg_stat_statements%'" \
      >>"$out/stmts-$run.txt"
  done
done; done
kill "${samplers[@]}" 2>/dev/null || true

python3 - "$out" "$DUR" "$label" <<'P'
import sys, bisect, glob, os
out, dur, label = sys.argv[1], float(sys.argv[2].rstrip('s')), sys.argv[3]
def series(path, scale):
    rows = [l.split() for l in open(path)]
    rows = [(float(a), float(b) * scale) for a, b in (r for r in rows if len(r) == 2)]
    ts = [a for a, _ in rows]
    def at(t):
        i = min(max(bisect.bisect_left(ts, t), 0), len(rows) - 1)
        return rows[i][1]
    return at
edb = series(out + '/cpu.txt', 1 / 100)       # clock ticks to seconds
pg = series(out + '/pgcpu.txt', 1 / 1e6)      # microseconds to seconds
for path in sorted(glob.glob(out + '/load-*.txt')):
    run = os.path.basename(path)[5:-4]
    stmts = {int(l.split()[0]): (float(l.split()[1]), float(l.split()[2]))
             for l in open(f'{out}/stmts-{run}.txt') if len(l.split()) == 3}
    for l in open(path):
        t, _, rest = l.partition(' ')
        f = rest.split()
        if len(f) == 7 and f[0].isdigit():
            t = float(t); conc = int(f[0]); ops = float(f[1]) * dur
            total, catalog = stmts.get(conc, (0.0, 0.0))
            print(f"{label}\t{run}\t{conc}\t{float(f[1]):.0f}\t{f[3]}\t{f[4]}\t{f[6]}"
                  f"\t{(edb(t) - edb(t - dur)) / ops * 1e6:.1f}\t{(pg(t) - pg(t - dur)) / ops * 1e6:.1f}"
                  f"\t{total / ops:.2f}\t{catalog / ops:.3f}")
        elif 'first error' in rest:
            print('#', label, run, rest.strip())
P
