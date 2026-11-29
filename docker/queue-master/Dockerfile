# Legacy path. Build with repository root as context:
#   docker build -f docker/queue-master/Dockerfile -t queue-master .
#
# Prefer the root Dockerfile for the same multi-stage image.

FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
        musl-tools \
        pkg-config \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-musl

WORKDIR /app
COPY Cargo.toml Cargo.lock* ./
RUN mkdir src && echo "fn main() {}" > src/main.rs \
    && cargo build --release --target x86_64-unknown-linux-musl \
    && rm -rf src
COPY src ./src
RUN touch src/main.rs \
    && cargo build --release --target x86_64-unknown-linux-musl

FROM alpine:3.20
ENV SERVICE_USER=myuser \
    SERVICE_UID=10001 \
    SERVICE_GROUP=mygroup \
    SERVICE_GID=10001
RUN addgroup -g ${SERVICE_GID} ${SERVICE_GROUP} \
    && adduser -D -H -G ${SERVICE_GROUP} -s /sbin/nologin -u ${SERVICE_UID} ${SERVICE_USER} \
    && apk add --no-cache ca-certificates libcap \
    && mkdir -p /usr/src/app
COPY --from=builder /app/target/x86_64-unknown-linux-musl/release/queue-master /usr/src/app/queue-master
RUN setcap 'cap_net_bind_service=+ep' /usr/src/app/queue-master \
    && chown -R ${SERVICE_USER}:${SERVICE_GROUP} /usr/src/app
USER ${SERVICE_USER}
WORKDIR /usr/src/app
EXPOSE 80
ENTRYPOINT ["/usr/src/app/queue-master", "--port=80"]
