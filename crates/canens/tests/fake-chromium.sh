#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Stand-in for Chromium in tests: answers the debugging pipe on the file
# descriptors 3 and 4. Settings come from an `env` file next to the path this
# script was started as (tests start it through a per-test symlink):
#   FAKE_CHROMIUM_SILENT   method after which it answers nothing more
#   FAKE_CHROMIUM_COOKIES  cookies of the browser, as JSON objects
# Next to that path it leaves an empty file for each method it was asked for,
# and `started` with the process ID of every run.
set -u

dir=$(dirname "$0")
FAKE_CHROMIUM_SILENT=
FAKE_CHROMIUM_COOKIES=
if [ -f "$dir/env" ]; then
    . "$dir/env"
fi
echo "$$" >>"$dir/started"
echo session >"$HOME/Cookies"

silent=
while IFS= read -r -d '' msg <&3; do
    [[ $msg =~ \"id\":([0-9]+) ]]
    id=${BASH_REMATCH[1]}
    [[ $msg =~ \"method\":\"([A-Za-z.]+)\" ]]
    method=${BASH_REMATCH[1]}
    : >"$dir/$method"
    if [ "$method" = "$FAKE_CHROMIUM_SILENT" ]; then
        silent=1
    fi
    if [ -n "$silent" ]; then
        continue
    fi
    case $method in
        Browser.getVersion) result='{"userAgent":"Chrome/140"}' ;;
        Target.getTargets) result='{"targetInfos":[{"type":"page","targetId":"t"}]}' ;;
        Target.attachToTarget) result='{"sessionId":"s"}' ;;
        Storage.getCookies) result="{\"cookies\":[$FAKE_CHROMIUM_COOKIES]}" ;;
        *) result='{}' ;;
    esac
    printf '{"id":%s,"result":%s}\0' "$id" "$result" >&4
    if [ "$method" = Browser.close ]; then
        # The end takes a second, without a child process that could outlive the test.
        read -r -t 1 <&3
        exit 0
    fi
done
