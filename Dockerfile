FROM rust:1.100.0-alpine3.22 AS builder

WORKDIR /src

RUN apk add --no-cache build-base ca-certificates

COPY Cargo.toml Cargo.lock ./
# 依存だけを先にビルドし、レイヤーのキャッシュを効かせる。src や migrations・openapi.json を変えても依存は再ビルドしない。
# RUSTFLAGS は依存のフィンガープリントに含まれるので、本ビルドと同じ条件にする。
RUN set -eux; \
    mkdir -p src; \
    : > src/lib.rs; \
    echo 'fn main() {}' > src/main.rs; \
    if [ "$(uname -m)" = x86_64 ]; then \
      export RUSTFLAGS='-C target-cpu=x86-64 -C target-feature=-aes,-avx,-avx2'; \
    fi; \
    cargo build --release --locked --bin api-hub; \
    rm -rf src

COPY src ./src
COPY migrations ./migrations
COPY openapi.json ./openapi.json

# COPY は元の mtime を保つので、依存のビルドより古いと cargo が再ビルドしない。触ってからビルドする。
RUN find src migrations openapi.json -type f -exec touch {} +

# x86_64 の旧CPUでも動く静的バイナリを生成する。
RUN if [ "$(uname -m)" = x86_64 ]; then \
      export RUSTFLAGS='-C target-cpu=x86-64 -C target-feature=-aes,-avx,-avx2'; \
    fi && \
    cargo build --release --locked --bin api-hub

# Runtime stage
FROM scratch

WORKDIR /

# Copy CA bundle for outbound TLS
COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt

# Copy the binary from the builder stage
COPY --from=builder /src/target/release/api-hub /api-hub
# migration は実行時に読む（sqlx の macros feature を使わない）。
COPY migrations /migrations

# Expose the port your application listens on
EXPOSE 3000

USER 65532:65532

# Run the application
CMD ["/api-hub"]
