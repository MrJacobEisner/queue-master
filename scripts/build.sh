#!/usr/bin/env bash
# Builds the queue-master image: GROUP=sockshop-rs COMMIT=dev ./scripts/build.sh
set -euo pipefail

GROUP=${GROUP:-sockshop-rs}
COMMIT=${COMMIT:-dev}
CODE_DIR=$(cd "$(dirname "$0")/.." && pwd)

if [[ "$(uname)" == "Darwin" ]]; then DOCKER_CMD=docker; else DOCKER_CMD="sudo docker"; fi

$DOCKER_CMD build -t "${GROUP}/queue-master:${COMMIT}" "$CODE_DIR"
