FROM rust:1.88-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY src/ src/
RUN cargo build --locked --release

FROM debian:bookworm-slim
WORKDIR /config
COPY --from=builder /build/target/release/minegate /usr/local/bin/minegate
ENV MINEGATE_CONFIG=/config/config.yaml
EXPOSE 25565 8000
EXPOSE 24454/udp
ENTRYPOINT ["minegate"]
