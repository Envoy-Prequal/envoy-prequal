# k8s images for the Prequal testbed. Built with buildkit/nerdctl straight into
# k3s's containerd (no Docker, no registry). Self-contained (every FROM is a
# pullable image) since buildkit can't resolve locally-loaded bases. k8s sets each
# container's command, so no entrypoint is baked.
#   nerdctl --address /run/k3s/containerd/containerd.sock --namespace k8s.io \
#     build --target ingress -t prequal-envoy:<tag> .
#   ...                                  --target backend -t prequal-backend:<tag> .

FROM rust:1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends clang libclang-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /work
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release

FROM node:22-alpine AS node-build
WORKDIR /app
COPY service/package*.json ./
RUN npm install
COPY service/tsconfig.json service/app.ts service/worker_task.ts ./
COPY service/work ./work
RUN npm run build

FROM envoyproxy/envoy:contrib-v1.38.2 AS ingress
COPY --from=builder /work/target/release/libprequal.so /envoy/extensions/libprequal.so
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions

FROM envoyproxy/envoy:v1.38.2 AS backend
# Python service variant (service-py/) instead of Node — CPython has no JIT, so this
# isolates whether the per-run warm-up hump is V8 tier-up. Same work model + HTTP surface.
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-pip ca-certificates \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY service-py/requirements.txt ./
# base image ships an old pip (pre-23.0): no --break-system-packages, and no PEP-668
# enforcement either, so a plain system install is fine.
RUN pip3 install --no-cache-dir -r requirements.txt
COPY service-py/app.py ./
COPY --from=builder /work/target/release/libprequal_responder.so /envoy/extensions/libprequal_responder.so
ENV PORT=3001
ENV ENVOY_DYNAMIC_MODULES_SEARCH_PATH=/envoy/extensions
