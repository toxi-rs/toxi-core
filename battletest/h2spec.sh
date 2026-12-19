#!/usr/bin/env bash
# h2spec against the cleartext h2 listener.
#
# NOT YET RUN. Both ways in were blocked in the session that wrote this:
# downloading the h2spec release binary was refused, and docker here needs a
# sudo password. Run it with whichever of these you have.
#
#   ./h2spec.sh docker     sudo docker run summerwind/h2spec
#   ./h2spec.sh binary     an h2spec already on PATH, or H2SPEC=/path/to/h2spec
#
# To get the binary by hand:
#   curl -sSL -o h2spec.tar.gz \
#     https://github.com/summerwind/h2spec/releases/download/v2.6.0/h2spec_linux_amd64.tar.gz
#   tar xzf h2spec.tar.gz
#
# h2spec expects prior-knowledge h2 on a cleartext port, which is what
# BT_VERSION=h2 serves.

set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CORE="$HERE/.."
PORT="${BT_PORT:-9320}"
MODE="${1:-binary}"
export CARGO_INCREMENTAL=0

cd "$CORE" || exit 1
cargo build -j2 --example battletest_server >/dev/null 2>&1 || { echo "build failed"; exit 1; }

BT_ADDR="0.0.0.0:$PORT" BT_VERSION=h2 BT_WORKERS=1 \
  "$CORE/target/debug/examples/battletest_server" &
SERVER=$!
trap 'kill $SERVER 2>/dev/null' EXIT

for _ in $(seq 1 100); do
  (exec 3<>/dev/tcp/127.0.0.1/"$PORT") 2>/dev/null && break
  sleep 0.1
done

case "$MODE" in
  docker)
    sudo docker run --rm --network host summerwind/h2spec \
      -h 127.0.0.1 -p "$PORT" --strict --timeout 5
    ;;
  binary)
    "${H2SPEC:-h2spec}" -h 127.0.0.1 -p "$PORT" --strict --timeout 5
    ;;
  *)
    echo "usage: h2spec.sh [docker|binary]"; exit 2
    ;;
esac
