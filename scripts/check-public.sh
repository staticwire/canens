#!/usr/bin/env bash
# Fail if tracked files contain personal paths, AI attribution or owner-private patterns.
# Extra patterns (one regex per line) may be placed in the untracked .public-denylist.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

patterns=(
    '/home/[a-z]'
    '~/dev/'
    'Co-Authored-By: Claude'
    'Generated with \[Claude'
    'noreply@anthropic\.com'
)
if [ -f .public-denylist ]; then
    while IFS= read -r line; do
        [ -n "$line" ] && patterns+=("$line")
    done < .public-denylist
fi

args=()
for p in "${patterns[@]}"; do
    args+=(-e "$p")
done

if git grep -nIE "${args[@]}" -- . ':(exclude)scripts/check-public.sh'; then
    echo "Forbidden patterns found (see above)." >&2
    exit 1
fi
