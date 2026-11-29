#!/usr/bin/env bash
# Build the queue-master image(s): one per directory under docker/.
#   GROUP=weaveworksdemos COMMIT=test ./scripts/build.sh
# Extra `docker build` arguments (e.g. proxy build args or
# `--secret id=ca,src=/path/ca.crt`) can be passed via DOCKER_BUILD_ARGS.

set -ev

SCRIPT_DIR=$(dirname "$0")

if [[ -z "$GROUP" ]] ; then
    echo "Cannot find GROUP env var"
    exit 1
fi

if [[ -z "$COMMIT" ]] ; then
    echo "Cannot find COMMIT env var"
    exit 1
fi

if [[ "$(uname)" == "Darwin" ]] || docker info >/dev/null 2>&1; then
    DOCKER_CMD=docker
else
    DOCKER_CMD="sudo docker"
fi
CODE_DIR=$(cd "$SCRIPT_DIR/.."; pwd)
echo "$CODE_DIR"

# The Rust binary is compiled inside the multi-stage Dockerfile, so no host
# toolchain is needed. The build context is the repository root.
for m in "$CODE_DIR"/docker/*/; do
    REPO=${GROUP}/$(basename "$m")
    DOCKER_BUILDKIT=1 $DOCKER_CMD build ${DOCKER_BUILD_ARGS:-} \
        -t "${REPO}:${COMMIT}" -f "$m/Dockerfile" "$CODE_DIR"
done
