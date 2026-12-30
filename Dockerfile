# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

FROM gcr.io/distroless/cc-debian12:nonroot AS runtime
COPY --from=builder /app/target/release/flux-engine /usr/local/bin/flux-engine

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/flux-engine"]
CMD ["serve", "--bind", "0.0.0.0:8080", "--data-dir", "/tmp/flux_data"]
