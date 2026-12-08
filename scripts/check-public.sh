#!/usr/bin/env bash
# Fail if tracked files contain personal paths, AI attribution or owner-private patterns.
# Extra patterns (one regex per line) may be placed in the untracked .public-denylist.
# Blank lines and lines starting with '#' in .public-denylist are skipped.
# Exit codes: 0 clean, 1 forbidden pattern found, 2 git grep error (e.g. invalid regex).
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
    while IFS= read -r line || [ -n "$line" ]; do
        if [ -z "$line" ] || [[ "$line" == \#* ]]; then
            continue
        fi
        patterns+=("$line")
    done < .public-denylist
fi

args=()
for p in "${patterns[@]}"; do
    args+=(-e "$p")
done

status=0
git grep -nIE "${args[@]}" -- . ':(exclude)scripts/check-public.sh' || status=$?
case "$status" in
    0)
        echo "Forbidden patterns found (see above)." >&2
        exit 1
        ;;
    1)
        ;;
    *)
        echo "git grep failed with exit $status (check the denylist patterns)." >&2
        exit 2
        ;;
esac
