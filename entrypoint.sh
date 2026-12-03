#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="${ROOT_DIR}/src"
export PYTHONPATH="${SRC_DIR}${PYTHONPATH:+:${PYTHONPATH}}"

PROCESS_TYPE="${PROCESS_TYPE:-}"

case "${PROCESS_TYPE}" in
    translator)
        exec python3 "${SRC_DIR}/translator.py"
        ;;
    downloader)
        exec python3 "${SRC_DIR}/downloader.py"
        ;;
    uploader)
        exec python3 "${SRC_DIR}/uploader.py"
        ;;
    infofetcher)
        if [[ -z "${CHANNEL_ID:-}" || -z "${CHANNEL_NAME:-}" ]]; then
            echo "Usage: PROCESS_TYPE=infofetcher CHANNEL_ID=<channel-id> CHANNEL_NAME=<channel-name> ./entrypoint.sh" >&2
            exit 2
        fi
        exec python3 "${SRC_DIR}/infofetcher.py" --channel-id="${CHANNEL_ID}" --channel-name="${CHANNEL_NAME}"
        ;;
    demo_offline)
        exec python3 "${ROOT_DIR}/scripts/demo_offline_pipeline.py" "$@"
        ;;
    demo_middleware)
        exec python3 "${ROOT_DIR}/scripts/demo_real_middleware.py" "$@"
        ;;
    *)
        echo "Unknown process type: '${PROCESS_TYPE}'. Supported: translator | downloader | uploader | infofetcher | demo_offline | demo_middleware" >&2
        exit 1
        ;;
esac
