FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release -j2 && strip target/release/queue-master

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libcap2-bin \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 queue-master \
    && useradd --uid 10001 --gid 10001 --no-create-home queue-master
COPY --from=build /build/target/release/queue-master /usr/local/bin/queue-master
RUN setcap cap_net_bind_service=+ep /usr/local/bin/queue-master
USER 10001:10001
EXPOSE 80
ENTRYPOINT ["/usr/local/bin/queue-master"]
