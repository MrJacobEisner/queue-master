#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

GROUP="${GROUP:-weaveworksdemos}"
COMMIT="${COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo local)}"
IMAGE="${GROUP}/queue-master:${COMMIT}"

echo "Building ${IMAGE}"
docker build -t "${IMAGE}" -t "${GROUP}/queue-master:latest" .
echo "Built ${IMAGE}"
