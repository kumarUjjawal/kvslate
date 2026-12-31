# syntax=docker/dockerfile:1
FROM rust:1.95.0-slim-trixie@sha256:e14e87345b4d5964ddcc3491d27ee046a0f23820f340c3c1e24da6880141f7c0 AS build
ARG TARGETARCH
WORKDIR /build
RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake make \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src/ src/
RUN --mount=type=cache,id=kvslate-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=kvslate-target-${TARGETARCH},target=/build/target \
    cargo build --release --locked --bins --config profile.release.strip=true \
    && install -D -t /out target/release/kvslated target/release/kvslate-migrate target/release/kvslate-supervisor

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates redis-tools \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 999 kvslate \
    && useradd --uid 999 --gid 999 --no-create-home --home-dir /var/lib/kvslate kvslate \
    && install -d -o 999 -g 999 -m 0700 /var/lib/kvslate
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/kvslate/

ARG SOURCE
ARG VERSION
ARG REVISION
LABEL org.opencontainers.image.source="$SOURCE" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$REVISION" \
      org.opencontainers.image.licenses="Apache-2.0"

ENV KVSLATE_DATA_DIR=/var/lib/kvslate \
    KVSLATE_LISTEN=0.0.0.0:6379
USER 999:999
VOLUME ["/var/lib/kvslate"]
EXPOSE 6379
STOPSIGNAL SIGTERM
# Probe the configured listener. The authentication error is also a valid RESP reply.
# The probe sends no credentials. Clients must verify the TLS certificate.
HEALTHCHECK --interval=5s --timeout=2s --start-period=10s --retries=2 \
    CMD address=${KVSLATE_LISTEN%:*}; port=${KVSLATE_LISTEN##*:}; \
        address=${address#\[}; address=${address%\]}; \
        case "$address" in 0.0.0.0) address=127.0.0.1;; ::) address=::1;; esac; \
        set -- -h "$address" -p "$port" --raw; \
        if [ -n "${KVSLATE_TLS_CERT:-}" ]; then set -- "$@" --tls --insecure; fi; \
        reply=$(unset REDISCLI_AUTH; redis-cli "$@" PING) && \
        { [ "$reply" = PONG ] || [ "$reply" = 'NOAUTH Authentication required.' ]; }
ENTRYPOINT ["kvslated"]
