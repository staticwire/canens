# Canens

Canens is an open-source, self-hosted music bot for Matrix. It joins a Matrix
room and plays audio into the room's call, driven by chat commands.

**Status: pre-release.** Interfaces, configuration and storage formats may
change without notice.

## Self-hosted only

Canens is a tool you deploy and run yourself. The authors do not operate or
provide any hosted service, instance or account. Whoever deploys Canens is
solely responsible for how it is used, including complying with the terms of
service of every third-party service and content source it connects to.

## Quick start

Canens ships as a single container image with everything inside (ffmpeg,
Deno and yt-dlp included). Put the bot's Matrix password in `./secrets/matrix_password`
(readable by uid 10001), then:

```sh
docker run -d --name canens --restart unless-stopped \
  --read-only --tmpfs /tmp:exec \
  -p 127.0.0.1:8080:8080 \
  -v canens-data:/data \
  -v "$PWD/secrets/matrix_password:/run/secrets/matrix_password:ro" \
  -e CANENS_MATRIX__HOMESERVER=https://matrix.example.org \
  -e CANENS_MATRIX__USER=@canens:example.org \
  -e CANENS_MATRIX__PASSWORD_FILE=/run/secrets/matrix_password \
  staticwire/canens:edge
```

The `edge` tag follows the main branch; `latest` appears with the first
release (v0.1.0). The named volume `canens-data` is initialised from the image,
so it is writable by the container user. To keep the state in a host directory
instead, create it and hand it to uid 10001 first
(`mkdir data && sudo chown 10001:10001 data`), then use `-v "$PWD/data:/data"`.

The same setup as Docker Compose is in [compose.example.yaml](compose.example.yaml).
Optionally mount a config file at `/config/canens.toml` (see
[canens.example.toml](canens.example.toml)); every setting can also be given as a
`CANENS_<SECTION>__<KEY>` environment variable, and secrets can be passed with the
`*_FILE` variant. The image runs as uid 10001; `/data` holds the state and must be
writable by that user (`canens run` exits with an error naming the directory
otherwise).

The root filesystem can stay read-only, but `/tmp` must be a tmpfs mounted with
`exec` (yt-dlp unpacks itself there and Deno keeps its cache there; the image sets
`XDG_CACHE_HOME=/tmp/cache` and `DENO_DIR=/tmp/cache/deno`). Mounting a volume at
`/cache` is optional; later versions may use it.

## First run

1. Create an account for the bot on your homeserver. Do not sign in to it from Element or any other client; the bot owns the account.
2. Start the bot as shown above. On the first start it sets up end-to-end encryption and writes the recovery key to `/data/recovery-key.txt`. It also logs the key once. Save the key outside the container: it is the only way to restore the bot's encryption identity after a lost volume. To restore, pass the key as `CANENS_MATRIX__RECOVERY_KEY_FILE`.
3. Run `docker exec canens canens doctor`. It prints `ok` or `FAIL` for each check and exits 1 if any failed. The checks cover the configuration, the data directory, the homeserver, the bot's login, the LiveKit server announced for calls, cross-signing, ffmpeg, yt-dlp and Deno. It does not print secrets.
4. Invite the bot to a room. Without `admins` or `[invites]` lists the bot declines every invite; see [canens.example.toml](canens.example.toml).
5. Start a call in the room and send `!play <link>`. Send `!help` for the list of commands and `!help <command>` for details. The prefix is configurable per bot and per room.

The homeserver must support sliding sync ([MSC4186](https://github.com/matrix-org/matrix-spec-proposals/pull/4186)) and announce a LiveKit server for calls.

## Permissions

Bot admins (the `admins` setting) pass every check. Moderators (power level 50 and above) hold every permission unless a room rule denies it. Other members may add tracks, manage and skip their own tracks, and bring the bot into the call. `!perm` shows the room's rules and, for users with the `settings` permission, changes them; the rules live in a room state event.

## Checking a link

`canens probe` looks a link up with the configured sources and decodes the
first few seconds of its first track, without joining any room. It prints what
it found and the audio levels, and exits non-zero if the link does not play:

```sh
docker run --rm --read-only --tmpfs /tmp:exec \
  staticwire/canens:edge probe https://radio.example.org/stream
```

`--seconds` sets how much audio to decode. It needs no Matrix account; pass the
same configuration file or `CANENS_*` variables as the bot to check with its
source settings.

## Building

```sh
cargo build --workspace
```

## License

Canens is licensed under the GNU Affero General Public License, version 3 or
(at your option) any later version. See [LICENSE](LICENSE).
