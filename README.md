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
