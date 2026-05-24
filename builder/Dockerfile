FROM rust:1-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
    clang libclang-dev protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /work
