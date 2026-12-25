# syntax=docker/dockerfile:1
#
# Self-contained CUDA GPU miner image for cloud rental (vast.ai / RunPod / Lambda).
# Composes the miner (lattice-miner) and CUDA PoW worker built here with the Lattice
# node from the published node image. See deploy/gpu-entrypoint.sh for the run model.
#
# Run:  docker run --gpus all ghcr.io/0xlattice/lattice-miner-gpu:main
# libcuda is provided by the host driver via the NVIDIA container runtime.

# ── Stage 1: build the miner and the CUDA PoW worker (Rust) ──────────────────
# cudarc dynamically loads libcuda at run time and NVRTC-compiles the kernel, so the
# build needs only Rust — no CUDA toolkit (mirrors the linux-gpu-features CI job).
FROM rust:1-bookworm AS worker
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p lattice-miner -p lattice-miner-gpu --features lattice-miner-gpu/cuda

# ── The Lattice node (already built, static-swift-stdlib) ─────────────────────
FROM ghcr.io/0xlattice/lattice-node:7.0.1@sha256:699cf660e56d474db82a89ad2849dc673df5c02e047759e088107478cd9393ff AS node

# ── Hearth, which sells hosting beside the miner where SELL is set ────────────
FROM node:22-bookworm-slim AS hearth
# The release's own tarball, the one npm serves too, checked before it is installed.
ADD --checksum=sha256:a8358777aaef136f51c1bc4dd61113e73801a07fe778e4bdec75b903c107efbf https://github.com/hearthnet/hearth/releases/download/v4.0.3/hearthnet-hearth-4.0.3.tgz /tmp/hearth.tgz
RUN npm install --global --omit=dev /tmp/hearth.tgz

# ── Stage 2: the self-contained GPU miner ─────────────────────────────────────
# RUNTIME base (not devel): the only CUDA piece needed at run time is libnvrtc (cudarc
# NVRTC-compiles the kernel); libcuda.so.1 is injected from the host driver by the NVIDIA
# container runtime. The devel base drags in the whole toolkit (~7GB unpacked → slow cold
# pulls on every fresh rental host); runtime + the single cuda-nvrtc package is ~half that.
# The Swift binaries are static-swift-stdlib but still link the node's shared apt deps, so
# install the same set the node image uses.
FROM nvidia/cuda:12.6.1-runtime-ubuntu22.04

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    cuda-nvrtc-12-6 \
    curl \
    dnsutils \
    jq \
    libatomic1 \
    libcurl4 \
    libjavascriptcoregtk-4.1-0 \
    libsqlite3-0 \
    libxml2 \
    procps \
    && rm -rf /var/lib/apt/lists/*

COPY --from=node /usr/local/bin/lattice-node            /usr/local/bin/lattice-node
COPY --from=node /usr/local/bin/lattice                 /usr/local/bin/lattice
# The miner: rounds, recipients per chain from RECIPIENTS, and the worker below.
COPY --from=worker /src/target/release/lattice-miner     /usr/local/bin/lattice-miner
COPY --from=worker /src/target/release/lattice-miner-gpu /usr/local/bin/lattice-miner-gpu
COPY --from=hearth /usr/local/bin/node                   /usr/local/bin/node
COPY --from=hearth /usr/local/lib/node_modules/@hearthnet /usr/local/lib/node_modules/@hearthnet
COPY deploy/seller-key.mjs /usr/local/lib/seller-key.mjs
COPY deploy/gpu-apps.mjs /usr/local/lib/gpu-apps.mjs
COPY deploy/seller.sh /usr/local/bin/seller
COPY deploy/gpu-entrypoint.sh /usr/local/bin/gpu-entrypoint
RUN chmod +x /usr/local/bin/gpu-entrypoint /usr/local/bin/seller

VOLUME /data
ENTRYPOINT ["/usr/local/bin/gpu-entrypoint"]
