FROM rust:1-alpine3.25
ENV RUSTFLAGS="-C strip=debuginfo"
WORKDIR /app
COPY . .
RUN --mount=type=cache,target=/var/cache/buildkit \
    CARGO_HOME=/var/cache/buildkit/cargo \
    CARGO_TARGET_DIR=/var/cache/buildkit/target \
    cargo build --release --locked && \
    cp -v /var/cache/buildkit/target/release/crashout /

FROM alpine:3.25
COPY --from=0 /crashout /
USER nobody
ENTRYPOINT ["/crashout"]
