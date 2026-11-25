# ==============================================================================
# Multi-Stage Dockerfile para DFS-Rust (Orquestador y Workers) usando Cargo-Chef
# ==============================================================================

# ------------------------------------------------------------------------------
# 1. Base Chef: Entorno con Rust y cargo-chef
# ------------------------------------------------------------------------------
FROM rust:slim-bookworm AS chef
RUN cargo install cargo-chef --locked
RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app

# ------------------------------------------------------------------------------
# 2. Planner: Analiza el workspace y extrae el recipe de dependencias
# ------------------------------------------------------------------------------
FROM chef AS planner
COPY . .
RUN cargo chef prepare --recipe-path recipe.json

# ------------------------------------------------------------------------------
# 3. Cacher: Compila y cachea exclusivamente las dependencias del workspace
# ------------------------------------------------------------------------------
FROM chef AS cacher
COPY --from=planner /app/recipe.json recipe.json
COPY proto proto
COPY crates/orchestrator/migrations crates/orchestrator/migrations
RUN cargo chef cook --release --recipe-path recipe.json

# ------------------------------------------------------------------------------
# 4. Builder: Compila los binarios de producción a partir del código fuente
# ------------------------------------------------------------------------------
FROM chef AS builder
COPY . .
COPY --from=cacher /app/target target
COPY --from=cacher $CARGO_HOME $CARGO_HOME
RUN cargo build --release --bin orchestrator --bin worker

# ------------------------------------------------------------------------------
# 5. Runtime Orchestrator: Imagen mínima para el plano de control
# ------------------------------------------------------------------------------
FROM debian:bookworm-slim AS orchestrator
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/orchestrator /usr/local/bin/orchestrator
EXPOSE 3000 50050
ENTRYPOINT ["/usr/local/bin/orchestrator"]

# ------------------------------------------------------------------------------
# 6. Runtime Worker: Imagen mínima para los daemons de almacenamiento local
# ------------------------------------------------------------------------------
FROM debian:bookworm-slim AS worker
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /app/target/release/worker /usr/local/bin/worker
EXPOSE 50051
ENTRYPOINT ["/usr/local/bin/worker"]
