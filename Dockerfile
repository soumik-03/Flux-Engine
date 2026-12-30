# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src
RUN cargo build --release && mkdir -p /data && chown 65532:65532 /data

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
COPY --from=builder /app/target/release/flux-engine /usr/local/bin/flux-engine
COPY --from=builder --chown=65532:65532 /data /data

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/flux-engine"]
CMD ["serve", "--bind", "0.0.0.0:8080", "--data-dir", "/data"]
