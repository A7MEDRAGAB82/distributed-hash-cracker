#!/usr/bin/env sh
set -eu

usage() {
    cat <<EOF
Usage: sh mobile/run-mobile-worker.sh [--build] <coordinatorIp> [port=5000] [workerId=auto] [threads=auto]

Compiles (when needed) and runs mobile.MobileWorker on Android Termux (OpenJDK 17).

Arguments:
  --build         Force recompilation of mobile worker classes before running
  coordinatorIp   Coordinator LAN IP or hostname (required)
  port            Coordinator TCP port           (default: 5000)
  workerId        Unique mobile worker ID        (default: auto -> mobile-<hostname>)
  threads         Worker thread count or 'auto'  (default: auto -> 1..4 conservative cores/2)

Examples:
  sh mobile/run-mobile-worker.sh 192.168.1.10
  sh mobile/run-mobile-worker.sh 192.168.1.10 5000 mobile-pixel 2
  sh mobile/run-mobile-worker.sh --build 192.168.1.10 5000 auto auto
EOF
}

FORCE_BUILD=0
if [ $# -gt 0 ]; then
    case "$1" in
        -h|--help)
            usage
            exit 0
            ;;
        --build)
            FORCE_BUILD=1
            shift
            ;;
    esac
fi

if [ $# -lt 1 ] || [ $# -gt 4 ]; then
    echo "Error: expected <coordinatorIp> and up to 3 optional arguments." >&2
    usage >&2
    exit 1
fi

COORDINATOR_IP="$1"
PORT="${2:-5000}"
WORKER_ID="${3:-auto}"
THREADS="${4:-auto}"

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
OUT_DIR="$REPO_DIR/out"

if ! command -v java >/dev/null 2>&1; then
    echo "Error: 'java' not found. In Termux, install JDK 17 with: pkg update && pkg install openjdk-17" >&2
    exit 1
fi

if [ "$FORCE_BUILD" -eq 1 ] || [ ! -f "$OUT_DIR/mobile/MobileWorker.class" ]; then
    if ! command -v javac >/dev/null 2>&1; then
        echo "Error: 'javac' not found. In Termux, install JDK 17 with: pkg update && pkg install openjdk-17" >&2
        exit 1
    fi
    echo "[mobile] Compiling Java 17 mobile worker classes into $OUT_DIR ..."
    mkdir -p "$OUT_DIR"
    javac --release 17 -Xlint:all -d "$OUT_DIR" \
        "$REPO_DIR"/protocol/*.java \
        "$REPO_DIR"/network/LineConnection.java \
        "$REPO_DIR"/network/TcpClient.java \
        "$REPO_DIR"/network/HeartbeatSender.java \
        "$REPO_DIR"/worker/KeyspaceConverter.java \
        "$REPO_DIR"/worker/ParallelCracker.java \
        "$REPO_DIR"/worker/WorkerNode.java \
        "$REPO_DIR"/mobile/MobileWorker.java
fi

exec java -cp "$OUT_DIR" mobile.MobileWorker "$COORDINATOR_IP" "$PORT" "$WORKER_ID" "$THREADS"
