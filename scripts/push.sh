#!/usr/bin/env bash
set -euo pipefail

: "${GROUP:?Set GROUP to the image namespace}"
: "${COMMIT:?Set COMMIT to the image tag}"
docker push "${GROUP}/queue-master:${COMMIT}"
