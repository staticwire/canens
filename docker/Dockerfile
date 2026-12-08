# syntax=docker/dockerfile:1

# Build: docker build -f docker/Dockerfile \
#   --build-arg FFMPEG_VERSION=$(cat docker/ffmpeg.version) \
#   --build-arg DENO_VERSION=$(cat docker/deno.version) \
#   --build-arg YT_DLP_VERSION=$(cat docker/yt-dlp.version) -t canens:dev .
#
# Runtime layer order is deliberate, from least to most frequently changed:
#   1. system packages, user and directories
#   2. FFmpeg (version pinned in docker/ffmpeg.version)
#   3. the canens binary
#   4. Deno (version pinned in docker/deno.version)
#   5. yt-dlp (version pinned in docker/yt-dlp.version), always the top layer
# Bumping yt-dlp therefore rebuilds and re-pushes only the last layer.

# References of the upstream tool images (see below); these must precede every
# FROM. FFMPEG_VERSION and DENO_VERSION hold "<tag>@sha256:<index digest>", so
# a bump changes one file and the image is pinned by digest. YT_DLP_VERSION
# holds "<version>@sha256:<index digest>" once yt-dlp-update.yml writes it,
# after it verified the SLSA provenance of that digest.
ARG FFMPEG_VERSION
ARG DENO_VERSION
ARG YT_DLP_VERSION

# Keep the Rust version in step with rust-toolchain.toml and rust-version in
# Cargo.toml.
FROM rust:1.100-trixie@sha256:df62ac7989cb1de3fe91497ed50fdb5148534baafcb75bdabef0a5f7b965f7a2 AS builder
# A later plan adds clang 21 (apt.llvm.org) here for libwebrtc.
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked -p canens \
    && cp target/release/canens /canens

# Upstream images that supply tools to the runtime image. The references come
# from docker/*.version. FFmpeg has no official image; mwader/static-ffmpeg is a
# widely used static build (multi-arch). Deno publishes an official bin image.
# yt-dlp comes from a separate image built by the yt-dlp-docker repository
# (github.com/staticwire/yt-dlp-docker) from the official standalone binary,
# verified against the upstream SHA2-256SUMS and their signature.
FROM mwader/static-ffmpeg:${FFMPEG_VERSION} AS ffmpeg
FROM denoland/deno:bin-${DENO_VERSION} AS deno
FROM ghcr.io/staticwire/yt-dlp-docker:${YT_DLP_VERSION} AS yt-dlp

FROM debian:13.8-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0 AS runtime

# Layer 1: runtime packages, unprivileged user, directories.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates sqlite3 tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 canens \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /data --shell /usr/sbin/nologin canens \
    && mkdir -p /data /config /cache \
    && chown 10001:10001 /data /config /cache

# Layer 2: FFmpeg and ffprobe (static binaries).
COPY --from=ffmpeg /ffmpeg /ffprobe /usr/local/bin/

# Layer 3: the application binary.
COPY --from=builder /canens /usr/local/bin/canens

# Layer 4: Deno.
COPY --from=deno /deno /usr/local/bin/deno

# Layer 5 (last): yt-dlp.
COPY --from=yt-dlp /yt-dlp /usr/local/bin/yt-dlp

# The root filesystem is read-only at runtime: send yt-dlp and Deno caches to
# /tmp (mount it as tmpfs with exec, yt-dlp unpacks itself there).
ENV XDG_CACHE_HOME=/tmp/cache DENO_DIR=/tmp/cache/deno

USER 10001:10001
WORKDIR /data
EXPOSE 8080
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["canens","healthcheck"]
ENTRYPOINT ["tini","--","canens"]
CMD ["run"]
