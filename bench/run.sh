#!/bin/sh
set -eu

DIR=$(cd "$(dirname "$0")/.." && pwd)
COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-release"}
if [ ! -x "$COMPILER" ]; then
  COMPILER=${AVANT_COMPILER:-"$DIR/../avant/bin/avant-c-llvm"}
fi

REDIS_HOST=${REDIS_HOST:-127.0.0.1}
REDIS_PORT=${REDIS_PORT:-6379}
export REDIS_HOST REDIS_PORT

OUT=$(mktemp -d /tmp/avant-redis-bench.XXXXXX)
trap 'rm -rf "$OUT"' EXIT

"$COMPILER" compile "$DIR/bench/bench_avant.av" "$OUT/bench_avant" --release --cpu=native
cc -O3 -march=native -I"$DIR/c/libvalkey/include" -I"$DIR/c/libvalkey/include/valkey" -I"$DIR/c/libvalkey/src" \
  "$DIR/bench/bench_c.c" \
  "$DIR/c/libvalkey/src/adlist.c" \
  "$DIR/c/libvalkey/src/alloc.c" \
  "$DIR/c/libvalkey/src/async.c" \
  "$DIR/c/libvalkey/src/conn.c" \
  "$DIR/c/libvalkey/src/dict.c" \
  "$DIR/c/libvalkey/src/net.c" \
  "$DIR/c/libvalkey/src/read.c" \
  "$DIR/c/libvalkey/src/sds.c" \
  "$DIR/c/libvalkey/src/sockcompat.c" \
  "$DIR/c/libvalkey/src/valkey.c" \
  "$DIR/c/libvalkey/src/vkutil.c" \
  -lpthread -o "$OUT/bench_c"

echo "Running 3 rounds against $REDIS_HOST:$REDIS_PORT..."
for r in 1 2 3; do
  echo "--- Round $r ---"
  "$OUT/bench_c"
  "$OUT/bench_avant"
done
