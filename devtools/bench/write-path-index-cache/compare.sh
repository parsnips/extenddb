#!/usr/bin/env bash
# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0
#
# Compare item-write throughput with and without the write-path index cache.
#
#   compare.sh <baseline-binary> <candidate-binary>
#
# Three variants, measured in turn ROUNDS times (default 3) so that drift on
# the machine falls on all of them alike:
#
#   base   the baseline binary, as it comes
#   off    the candidate binary with the cache setting left out
#   on     the candidate binary with write_path_index_cache_ttl_ms = TTL_MS
#          (default 250)
#
# "off" against "base" says what the change costs a deployment that does not
# turn it on; "on" against "off" says what the cache buys. Prints one line per
# measurement, then the median of the rounds for each variant. See run.sh for
# the environment and for what the numbers do and do not mean.
set -euo pipefail
base=$1; cand=$2
here=$(cd "$(dirname "$0")" && pwd)
export BENCH_DIR=${BENCH_DIR:-$here/bench-out}
ROUNDS=${ROUNDS:-3}; TTL_MS=${TTL_MS:-250}
mkdir -p "$BENCH_DIR/results"
raw=$BENCH_DIR/results/compare.tsv; : >"$raw"
for r in $(seq 1 "$ROUNDS"); do
  for v in base off on; do
    echo "### $v round $r  load $(cut -d' ' -f1 /proc/loadavg)" >&2
    case $v in
      base) "$here/run.sh" "$base" "base-$r" ;;
      off)  "$here/run.sh" "$cand" "off-$r" ;;
      on)   "$here/run.sh" "$cand" "on-$r" "$TTL_MS" ;;
    esac | tee -a "$raw" >&2
  done
done
python3 - "$raw" <<'P'
import sys, statistics, collections
rows = collections.defaultdict(list)
for l in open(sys.argv[1]):
    if l.startswith('#'):
        print(l.rstrip()); continue
    f = l.rstrip('\n').split('\t')
    variant = f[0].rsplit('-', 1)[0]
    rows[(f[1], int(f[2]), variant)].append([float(x) for x in f[3:]])
med = {k: [statistics.median(c) for c in zip(*v)] for k, v in rows.items()}
print(f"{'workload':14s} {'conc':>4s} {'variant':7s} {'ops/s':>8s} {'vs base':>8s} {'p50 ms':>7s} {'p99 ms':>7s}"
      f" {'errors':>6s} {'edb us/op':>9s} {'pg us/op':>9s} {'stmts/op':>8s} {'catalog/op':>10s}")
for (run, conc) in sorted({(k[0], k[1]) for k in med}):
    for variant in ('base', 'off', 'on'):
        m = med.get((run, conc, variant))
        if not m:
            continue
        b = med.get((run, conc, 'base'))
        rel = f"{(m[0] / b[0] - 1) * 100:+.1f}%" if b else ''
        print(f"{run:14s} {conc:4d} {variant:7s} {m[0]:8.0f} {rel:>8s} {m[1]:7.2f} {m[2]:7.2f}"
              f" {m[3]:6.0f} {m[4]:9.1f} {m[5]:9.1f} {m[6]:8.2f} {m[7]:10.3f}")
P
