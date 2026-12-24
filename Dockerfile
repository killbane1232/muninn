FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
COPY internal/store/migrations internal/store/migrations
COPY third_party/huginn-messenger/crates/wire third_party/huginn-messenger/crates/wire
COPY third_party/huginn-messenger/crates/rns third_party/huginn-messenger/crates/rns
RUN cargo build --release --locked

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home rns && mkdir -p /data/rns && chown -R rns:rns /data
COPY --from=build /src/target/release/muninn-rns /usr/local/bin/muninn-rns
USER rns
WORKDIR /data
VOLUME ["/data"]
ENV MUNINN_RNS_CONFIG=/data/rns/config
EXPOSE 4242/tcp
ENTRYPOINT ["muninn-rns"]
