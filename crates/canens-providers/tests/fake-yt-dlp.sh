#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Stand-in for yt-dlp in tests. Settings come from an `env` file next to the
# path this script was started as (tests start it through a per-test symlink
# so parallel tests do not share state; the provider clears the environment):
#   FAKE_YTDLP_MODE     print | garbage | private | unavailable | signin |
#                       signin-video | age | fail | sleep
#   FAKE_YTDLP_FIXTURE  file printed in `print` mode
#   FAKE_YTDLP_ARGS     file that receives the arguments, one per line
#   FAKE_YTDLP_FILES    file that receives the contents of --cookies and
#                       --config-locations files
#   FAKE_YTDLP_ENV      file that receives the environment of every run
#   FAKE_YTDLP_PID      file that receives the process ID in `sleep` mode
set -eu

if [ -f "$(dirname "$0")/env" ]; then
    . "$(dirname "$0")/env"
fi

if [ -n "${FAKE_YTDLP_ENV:-}" ]; then
    env >>"$FAKE_YTDLP_ENV"
fi

if [ -n "${FAKE_YTDLP_ARGS:-}" ]; then
    {
        echo "HOME=${HOME:-}"
        echo "XDG_CACHE_HOME=${XDG_CACHE_HOME:-}"
        for arg in "$@"; do
            echo "$arg"
        done
    } >>"$FAKE_YTDLP_ARGS"
fi

prev=""
for arg in "$@"; do
    case "$prev" in
        --cookies | --config-locations)
            if [ -n "${FAKE_YTDLP_FILES:-}" ]; then
                cat "$arg" >>"$FAKE_YTDLP_FILES"
                echo >>"$FAKE_YTDLP_FILES"
            fi
            ;;
    esac
    prev="$arg"
done

if [ "${1:-}" = "--version" ]; then
    echo "2026.12.06"
    exit 0
fi

case "${FAKE_YTDLP_MODE:-print}" in
    print)
        cat "$FAKE_YTDLP_FIXTURE"
        ;;
    garbage)
        echo "this is not json {"
        ;;
    private)
        echo "ERROR: [youtube] exampleId01: Private video. Sign in if you've been granted access to this video" >&2
        exit 1
        ;;
    unavailable)
        echo "ERROR: [youtube] exampleId01: Video unavailable" >&2
        exit 1
        ;;
    signin)
        echo "ERROR: [youtube] exampleId01: Sign in to confirm you're not a bot. Use --cookies for the authentication." >&2
        exit 1
        ;;
    signin-video)
        echo "ERROR: [youtube] exampleId01: Please sign in. Use --cookies-from-browser or --cookies for the authentication." >&2
        exit 1
        ;;
    age)
        echo "ERROR: [youtube] exampleId01: Sign in to confirm your age. This video may be inappropriate for some users. Use --cookies-from-browser or --cookies for the authentication." >&2
        exit 1
        ;;
    fail)
        echo "ERROR: something went wrong at https://media.example.org/secret" >&2
        exit 1
        ;;
    sleep)
        if [ -n "${FAKE_YTDLP_PID:-}" ]; then
            echo "$$" >"$FAKE_YTDLP_PID"
        fi
        exec sleep 120
        ;;
esac
