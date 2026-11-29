#!/usr/bin/env bash
set -euo pipefail

: "${GROUP:?Set GROUP to the image namespace}"
: "${COMMIT:?Set COMMIT to the image tag}"
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
docker build -t "${GROUP}/queue-master:${COMMIT}" "$root"
