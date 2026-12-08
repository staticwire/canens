# syntax=docker/dockerfile:1

# Build: docker build -f docker/Dockerfile \
#   --build-arg DENO_VERSION=$(cat docker/deno.version) \
#   --build-arg YT_DLP_VERSION=$(cat docker/yt-dlp.version) -t canens:dev .
#
# Runtime layer order is deliberate, from least to most frequently changed:
#   1. system packages, user and directories
#   2. the canens binary
#   3. Deno (version pinned in docker/deno.version)
#   4. yt-dlp (version pinned in docker/yt-dlp.version), always the top layer
# Bumping yt-dlp therefore rebuilds and re-pushes only the last layer.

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

# Download stages reuse the builder base image (curl and unzip are present, no
# apt needed) so the runtime image carries no download tooling. The versions
# arrive as build args, which keeps each tool's cache key independent.
FROM rust:1.100-trixie AS deno
ARG TARGETARCH
ARG DENO_VERSION
# Verified against the SHA-256 file published with the release.
RUN set -eu; \
    : "${TARGETARCH:?}" "${DENO_VERSION:?}"; \
    case "${TARGETARCH}" in \
        amd64) target=x86_64-unknown-linux-gnu ;; \
        arm64) target=aarch64-unknown-linux-gnu ;; \
        *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    base="https://github.com/denoland/deno/releases/download/v${DENO_VERSION}"; \
    mkdir /dl; cd /dl; \
    curl -fsSL -O "${base}/deno-${target}.zip"; \
    curl -fsSL -O "${base}/deno-${target}.zip.sha256sum"; \
    sha256sum -c "deno-${target}.zip.sha256sum"; \
    unzip -q "deno-${target}.zip" deno -d /out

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

FROM debian:trixie-slim AS runtime

# Layer 1: runtime packages, unprivileged user, directories.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates sqlite3 tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 canens \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /data --shell /usr/sbin/nologin canens \
    && mkdir -p /data /config /cache \
    && chown 10001:10001 /data /config /cache

# Layer 2: the application binary.
COPY --from=builder /canens /usr/local/bin/canens

# Layer 3: Deno.
COPY --from=deno /out/deno /usr/local/bin/deno

# Layer 4 (last): yt-dlp.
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
