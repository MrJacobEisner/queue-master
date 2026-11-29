# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS build
# Keep parallelism modest by default; override with --build-arg CARGO_BUILD_JOBS=N.
ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS} \
    CARGO_TERM_COLOR=never
WORKDIR /src

# Build dependencies first so source edits don't invalidate this layer.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo 'fn main() {}' > src/main.rs \
    && touch src/lib.rs \
    && cargo build --release --locked --bin queue-master \
    && rm -rf src

COPY src ./src
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --locked --bin queue-master \
    && cp target/release/queue-master /queue-master

FROM debian:bookworm-slim

ARG SERVICE_UID=10001
ARG SERVICE_GID=10001

COPY --from=build /queue-master /usr/local/bin/queue-master

# Non-root user (same uid/gid as the original image's "myuser"), plus the
# file capability that lets it bind port 80 with `cap_drop: all` +
# `cap_add: NET_BIND_SERVICE`. libcap2-bin is only needed for setcap.
RUN groupadd --system --gid ${SERVICE_GID} queue-master \
    && useradd --system --uid ${SERVICE_UID} --gid ${SERVICE_GID} \
       --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin queue-master \
    && apt-get update \
    && apt-get install -y --no-install-recommends libcap2-bin \
    && setcap cap_net_bind_service=+ep /usr/local/bin/queue-master \
    && apt-get purge -y --auto-remove libcap2-bin \
    && rm -rf /var/lib/apt/lists/*

USER ${SERVICE_UID}:${SERVICE_GID}
ENV PORT=80 \
    RUST_LOG=info
EXPOSE 80
ENTRYPOINT ["/usr/local/bin/queue-master"]
