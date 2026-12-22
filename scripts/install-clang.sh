#!/usr/bin/env bash
# Install clang 21 from apt.llvm.org (libwebrtc needs it; Debian 13 and Ubuntu 24.04 ship older
# releases). The repository key is checked against the fingerprint pinned below before apt trusts it.
# Used by docker/Dockerfile and by the install-clang action. Run as root, or with sudo available.
set -euo pipefail

# LLVM Debian Archive Automatic Signing Key (21)
fingerprint=6084F3CF814B57C1CF12EFD515CF4D18AF4F7421
version=21

sudo=()
if [ "$(id -u)" -ne 0 ]; then
    sudo=(sudo)
fi

# apt-get can hang past its own timeouts when a mirror stalls. Only downloads go through here:
# killing dpkg would leave packages half installed.
apt_fetch() {
    local attempt
    for attempt in 1 2 3; do
        if "${sudo[@]}" timeout --signal=KILL 180 apt-get "$@"; then
            return 0
        fi
        echo "apt-get $1 failed or hung, attempt $attempt of 3" >&2
        sleep 5
    done
    return 1
}

apt_install() {
    apt_fetch install -y --no-install-recommends --download-only "$@"
    "${sudo[@]}" env DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends "$@"
}

apt_fetch update
apt_install ca-certificates curl gnupg

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl --proto '=https' --tlsv1.2 -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key -o "$work/llvm.asc"
gpg --batch --no-default-keyring --keyring "$work/llvm.gpg" --import "$work/llvm.asc"
# --with-colons: the "fpr" lines hold the fingerprints of the key and its subkeys
if ! gpg --batch --no-default-keyring --keyring "$work/llvm.gpg" --list-keys --with-colons |
    awk -F: '$1 == "fpr" { print $10 }' | grep -qx "$fingerprint"; then
    echo "error: apt.llvm.org key does not carry fingerprint $fingerprint" >&2
    exit 1
fi
# Export only the pinned key, so another key appended to the download never
# becomes an apt signer.
gpg --batch --no-default-keyring --keyring "$work/llvm.gpg" --export --output "$work/llvm.keyring" "$fingerprint"
"${sudo[@]}" install -D -m 0644 "$work/llvm.keyring" /etc/apt/keyrings/apt.llvm.org.gpg

codename=$(. /etc/os-release && echo "$VERSION_CODENAME")
echo "deb [signed-by=/etc/apt/keyrings/apt.llvm.org.gpg] https://apt.llvm.org/$codename/ llvm-toolchain-$codename-$version main" |
    "${sudo[@]}" tee /etc/apt/sources.list.d/llvm.list >/dev/null

apt_fetch update
# webrtc-sys also reads the GLib headers through pkg-config.
apt_install "clang-$version" "libclang-$version-dev" libglib2.0-dev pkg-config

# Point the build scripts of webrtc-sys and bindgen at it.
if [ -n "${GITHUB_ENV:-}" ]; then
    {
        echo "CC=clang-$version"
        echo "CXX=clang++-$version"
        echo "LIBCLANG_PATH=/usr/lib/llvm-$version/lib"
    } >>"$GITHUB_ENV"
fi
