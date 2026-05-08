# syntax=docker/dockerfile:1.7
# Assisted by GPT and Gemini

ARG RUST_VERSION=1.86

##### Build the dynamic module #####
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS rust_builder
ARG TARGETARCH

RUN --mount=type=cache,target=/var/cache/apt \
    --mount=type=cache,target=/var/lib/apt \
    apt-get update \
    && apt-get install -y --no-install-recommends \
    clang \
    lld \
    $(if [ "$TARGETARCH" = "arm64" ]; then echo "gcc-aarch64-linux-gnu"; fi)

WORKDIR /build

# Fetch the dependencies first to leverage Docker cache.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo "" > src/lib.rs
RUN cargo fetch
COPY src ./src

RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    case "$TARGETARCH" in \
    amd64) export TARGETTRIPLE=x86_64-unknown-linux-gnu ;; \
    arm64) export TARGETTRIPLE=aarch64-unknown-linux-gnu \
    export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc ;; \
    *) echo "Unsupported TARGETARCH: $TARGETARCH"; exit 1 ;; \
    esac && \
    rustup target add "$TARGETTRIPLE" && \
    cargo build --release --target="$TARGETTRIPLE" && \
    cp /build/target/"$TARGETTRIPLE"/release/libmy_lb.so /libmy_lb.so

##### Build the final image #####
FROM envoyproxy/envoy:v1.38.0 AS envoy
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
RUN mkdir -p /envoy/extensions
COPY --from=rust_builder /libmy_lb.so /envoy/extensions/libmy_lb.so