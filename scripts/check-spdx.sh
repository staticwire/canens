#!/usr/bin/env bash
# Every tracked Rust file must start with the SPDX license header.
set -euo pipefail

expected='// SPDX-License-Identifier: AGPL-3.0-or-later'
bad=()
while IFS= read -r f; do
    [ -f "$f" ] || continue
    if [ "$(head -n 1 "$f")" != "$expected" ]; then
        bad+=("$f")
    fi
done < <(git ls-files '*.rs')

if [ "${#bad[@]}" -gt 0 ]; then
    echo "Missing SPDX header in:" >&2
    printf '%s\n' "${bad[@]}"
    exit 1
fi
