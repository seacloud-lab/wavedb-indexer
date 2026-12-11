#!/bin/bash

set -e

export PYTHONPATH="$PYTHONPATH:/opt/wavedb/wavedb-indexer/"

INDEXER_SCRIPT="/opt/wavedb/wavedb-indexer/seaqa_indexer/script/index_local.py"

show_help() {
    cat <<EOF
Usage: $0 [options] --connection-id ID <update|clear>

Commands:
  update    Rebuild a connection's full-text and vector indexes
  clear     Delete a connection's full-text and vector indexes

Options:
  -h, --help                Show this help
  --log-file FILE           Log file path (default: output to terminal)
  --log-level LEVEL         Log level (default: info)
  --connection-id ID        Connection ID to operate on (required)

Examples:
  $0 --connection-id 25 update
  $0 --connection-id 25 --log-file /tmp/clear.log clear
EOF
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    show_help
    exit 0
fi

LOG_LEVEL="info"
LOG_FILE=""
TEMP_ARGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --log-file)
            [[ $# -ge 2 ]] || { echo "Error: --log-file requires a value" >&2; exit 2; }
            LOG_FILE="$2"
            shift 2
            ;;
        --log-level)
            [[ $# -ge 2 ]] || { echo "Error: --log-level requires a value" >&2; exit 2; }
            LOG_LEVEL="$2"
            shift 2
            ;;
        *)
            TEMP_ARGS+=("$1")
            shift
            ;;
    esac
done

CMD_ARGS=(--loglevel "$LOG_LEVEL")
if [[ -n "$LOG_FILE" ]]; then
    CMD_ARGS+=(--logfile "$LOG_FILE")
fi
CMD_ARGS+=("${TEMP_ARGS[@]}")

exec python "$INDEXER_SCRIPT" "${CMD_ARGS[@]}"
