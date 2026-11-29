# Multi-stage build for the Rust queue-master.
# Build from the repository root:
#   docker build -t weaveworksdemos/queue-master .   (identical to docker/queue-master/Dockerfile)
#
# Behind a TLS-intercepting proxy, pass the CA bundle as an (optional) secret:
#   --secret id=ca,src=/path/to/ca-bundle.crt
# plus the usual HTTPS_PROXY build args. Without the secret the build is unchanged.

FROM rust:1.91-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=secret,id=ca,required=false \
    --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    if [ -s /run/secrets/ca ]; then \
        export CARGO_HTTP_CAINFO=/run/secrets/ca SSL_CERT_FILE=/run/secrets/ca; \
    fi && \
    cargo build --release --locked --bin queue-master && \
    cp target/release/queue-master /queue-master

FROM debian:bookworm-slim
LABEL org.opencontainers.image.title="queue-master" \
      org.opencontainers.image.description="Sock Shop queue-master (Rust)" \
      org.opencontainers.image.source="https://github.com/microservices-demo/queue-master"
COPY --from=build /queue-master /usr/local/bin/queue-master
ENV PORT=80 \
    RUST_LOG=info
EXPOSE 80
# Runs as root (like the Java image did) so it can bind port 80 and, when
# SPAWN_WORKERS=true, talk to a bind-mounted /var/run/docker.sock (owned by
# root:docker, mode 660). To run unprivileged instead use e.g.
#   --user 10001:$(stat -c %g /var/run/docker.sock) -e PORT=8080
# or keep port 80 with --cap-add NET_BIND_SERVICE --sysctl net.ipv4.ip_unprivileged_port_start=0.
USER root
ENTRYPOINT ["/usr/local/bin/queue-master"]
