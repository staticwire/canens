# syntax=docker/dockerfile:1
# check=skip=InvalidDefaultArgInFrom

# Build: docker build -f docker/Dockerfile \
#   --build-arg YT_DLP_VERSION=$(cat docker/yt-dlp.version) -t canens:dev .
#
# Runtime layer order is deliberate, from least to most frequently changed:
#   1. system packages, user and directories
#   2. FFmpeg and ffprobe
#   3. the canens binary
#   4. Deno
#   5. yt-dlp, always the top layer
# A new yt-dlp release therefore rebuilds and re-pushes only the last layer.

# The tool image (see below); this must precede every FROM. YT_DLP_VERSION holds
# "<tag>@sha256:<index digest>" from docker/yt-dlp.version, which
# update.yml writes after it verified the SLSA provenance of that digest.
ARG YT_DLP_VERSION

# Keep the Rust version in step with rust-toolchain.toml and rust-version in
# Cargo.toml.
FROM rust:1.100-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS builder
# libwebrtc (webrtc-sys) needs clang 21, newer than Debian 13 ships.
COPY scripts/install-clang.sh /usr/local/bin/install-clang.sh
RUN install-clang.sh && rm -rf /var/lib/apt/lists/*
ENV CC=clang-21 CXX=clang++-21 LIBCLANG_PATH=/usr/lib/llvm-21/lib
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked -p canens \
    && cp target/release/canens /canens

# yt-dlp, FFmpeg, ffprobe and Deno all come from the runtime image of
# yt-dlp-docker (github.com/staticwire/yt-dlp-docker), which builds them from
# official upstream releases and checks each against its upstream checksums or
# signature. Its FFmpeg is dynamically linked against glibc only, so it needs a
# Debian-based image like this one.
FROM ghcr.io/staticwire/yt-dlp-docker:${YT_DLP_VERSION} AS tools

FROM debian:13.8-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS runtime

# Layer 1: runtime packages, unprivileged user, directories.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates sqlite3 tini \
       chromium xvfb fonts-liberation \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 canens \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /data --shell /usr/sbin/nologin canens \
    && mkdir -p /data /config /cache \
    && chown 10001:10001 /data /config /cache

# Chromium of the YouTube sign-in opens Google and YouTube addresses only.
COPY docker/chromium-policy.json /etc/chromium/policies/managed/canens.json

# Layer 2: FFmpeg and ffprobe, with the licenses of the bundled tools.
COPY --from=tools /usr/local/bin/ffmpeg /usr/local/bin/ffprobe /usr/local/bin/
COPY --from=tools /usr/share/licenses/ /usr/share/licenses/

# Layer 3: the application binary.
COPY --from=builder /canens /usr/local/bin/canens

# Layer 4: Deno.
COPY --from=tools /usr/local/bin/deno /usr/local/bin/deno

# Layer 5 (last): yt-dlp.
COPY --from=tools /usr/local/bin/yt-dlp /usr/local/bin/yt-dlp

# The root filesystem is read-only at runtime: send yt-dlp and Deno caches to
# /tmp (mount it as tmpfs with exec, yt-dlp unpacks itself there).
ENV XDG_CACHE_HOME=/tmp/cache DENO_DIR=/tmp/cache/deno
# Containers lack the user namespaces that the Chromium sandbox needs.
ENV CANENS_YOUTUBE__CHROMIUM_SANDBOX=false

USER 10001:10001
WORKDIR /data
EXPOSE 23648
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["canens","healthcheck"]
ENTRYPOINT ["tini","--","canens"]
CMD ["run"]
