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

# Tags of the upstream tool images (see below); these must precede every FROM.
ARG FFMPEG_VERSION
ARG DENO_VERSION

# Keep the Rust version in step with rust-toolchain.toml and rust-version in
# Cargo.toml.
FROM rust:1.100-trixie AS builder
# A later plan adds clang 21 (apt.llvm.org) here for libwebrtc.
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/build/target \
    cargo build --release --locked -p canens \
    && cp target/release/canens /canens

# The yt-dlp stage reuses the builder base image (curl is present, no apt
# needed) so the runtime image carries no download tooling. The version arrives
# as a build arg, which keeps its cache key independent.
FROM rust:1.100-trixie AS yt-dlp
ARG TARGETARCH
ARG YT_DLP_VERSION
# Verified against the SHA2-256SUMS file published with the release.
RUN set -eu; \
    : "${TARGETARCH:?}" "${YT_DLP_VERSION:?}"; \
    case "${TARGETARCH}" in \
        amd64) asset=yt-dlp_linux ;; \
        arm64) asset=yt-dlp_linux_aarch64 ;; \
        *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    base="https://github.com/yt-dlp/yt-dlp/releases/download/${YT_DLP_VERSION}"; \
    mkdir /dl /out; cd /dl; \
    curl -fsSL -O "${base}/${asset}"; \
    curl -fsSL -O "${base}/SHA2-256SUMS"; \
    grep " ${asset}\$" SHA2-256SUMS | sha256sum -c -; \
    install -m 0755 "${asset}" /out/yt-dlp

# Upstream images that supply tools to the runtime image. The tags come from
# docker/*.version. FFmpeg has no official image; mwader/static-ffmpeg is a
# widely used static build (multi-arch). Deno publishes an official bin image.
FROM mwader/static-ffmpeg:${FFMPEG_VERSION} AS ffmpeg
FROM denoland/deno:bin-${DENO_VERSION} AS deno

FROM debian:trixie-slim AS runtime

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
COPY --from=yt-dlp /out/yt-dlp /usr/local/bin/yt-dlp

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
