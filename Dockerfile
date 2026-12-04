# syntax=docker/dockerfile:1
# Build the bot and embed its verification page into the executable.
FROM rust:1.100-bookworm AS builder
WORKDIR /build

RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY rust-core/Cargo.toml rust-core/Cargo.lock ./rust-core/
COPY rust-core/src ./rust-core/src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/rust-core/target \
    cargo build --manifest-path rust-core/Cargo.toml --release --locked \
    && install -D /build/rust-core/target/release/rust-core /out/telegram-bot

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates gosu libssl3 libz1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system bot \
    && useradd --system --gid bot --home-dir /app --no-create-home bot \
    && install -d -o bot -g bot /app/data

WORKDIR /app
COPY --from=builder --chown=bot:bot /out/telegram-bot /usr/local/bin/telegram-bot
COPY --chmod=755 docker-entrypoint.sh /usr/local/bin/docker-entrypoint
ENV DATABASE_PATH=/app/data/bot.db
ENV TURNSTILE_LISTEN_ADDR=0.0.0.0:8080
ENTRYPOINT ["/usr/local/bin/docker-entrypoint"]
CMD ["/usr/local/bin/telegram-bot"]
