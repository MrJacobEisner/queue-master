FROM rust:1.90-bookworm AS build
WORKDIR /usr/src/queue-master
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=secret,id=cargo-ca \
    if [ -f /run/secrets/cargo-ca ]; then export CARGO_HTTP_CAINFO=/run/secrets/cargo-ca; fi \
    && cargo build --locked --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libcap2-bin \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/src/queue-master/target/release/queue-master /usr/local/bin/queue-master
RUN setcap cap_net_bind_service=+ep /usr/local/bin/queue-master
USER 10001:10001
EXPOSE 80
ENV PORT=80
ENTRYPOINT ["/usr/local/bin/queue-master"]
