# syntax=docker/dockerfile:1
FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
# Cache dependency builds separately from the application sources.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
    && cargo build --release --locked && rm -rf src
COPY src ./src
RUN touch src/main.rs src/lib.rs && cargo build --release --locked

FROM alpine:3.20
ENV SERVICE_USER=myuser \
    SERVICE_UID=10001 \
    SERVICE_GROUP=mygroup \
    SERVICE_GID=10001
COPY --from=build /src/target/release/queue-master /usr/local/bin/queue-master
# Allow the non-root user to bind port 80 (compose drops all caps except NET_BIND_SERVICE).
RUN addgroup -g ${SERVICE_GID} ${SERVICE_GROUP} \
    && adduser -g "queue-master user" -D -H -G ${SERVICE_GROUP} -s /sbin/nologin -u ${SERVICE_UID} ${SERVICE_USER} \
    && apk add --no-cache libcap \
    && setcap 'cap_net_bind_service=+ep' /usr/local/bin/queue-master \
    && apk del libcap
USER ${SERVICE_USER}
EXPOSE 80
ENTRYPOINT ["/usr/local/bin/queue-master", "--port=80"]
