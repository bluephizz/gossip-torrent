FROM rust:1-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY tests ./tests
RUN cargo build --release

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        iproute2 \
        iputils-ping \
        iptables \
        procps \
        tcpdump \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/gossip-torrent /usr/local/bin/gtor

ENTRYPOINT ["/usr/local/bin/gtor"]
