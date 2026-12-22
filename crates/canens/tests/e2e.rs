// SPDX-License-Identifier: AGPL-3.0-or-later

//! End to end: the bot, run as the `canens` binary, plays a tone into a real
//! encrypted `MatrixRTC` call on the matrix-rust-rtc stand, and a listener in
//! the call hears it. Then the bot writes to the listener, its admin, that
//! `YouTube` asks for a sign-in.
//!
//! Needs the stand (`demo/backend` of matrix-rust-rtc, the services of its
//! first homeserver) and `CANENS_E2E_HOMESERVER`, its client API URL, e.g.
//! `http://localhost:8008`:
//!
//! ```sh
//! CANENS_E2E_HOMESERVER=http://localhost:8008 \
//!     cargo test -p canens --test e2e -- --ignored --nocapture
//! ```
//!
//! Also needs `ffmpeg` (`CANENS_TEST_FFMPEG` or `PATH`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss
)]

#[path = "e2e/listener.rs"]
mod listener;
mod support;

use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::ruma::UserId;
use tokio::process::{Child, Command};

use listener::{Call, Listener, wait_for_notice};

/// Environment variable with the client API URL of the stand's homeserver.
const HOMESERVER_ENV: &str = "CANENS_E2E_HOMESERVER";
/// Longest wait for the bot to log in, sync and accept the invite.
const BOT_JOIN: Duration = Duration::from_secs(120);
/// Longest run of the whole scenario, bot log printing excluded.
const OVERALL: Duration = Duration::from_secs(600);
/// Longest wait for one request of the test's HTTP client.
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest wait for the bot to start its own call after `!play`.
const BOT_CALL: Duration = Duration::from_secs(60);
/// How soon after `!stop` the bot must be out of the call.
const LEAVE_WITHIN: Duration = Duration::from_secs(5);
/// Longest wait for each step of the direct chat with the bot.
const DIRECT_CHAT: Duration = Duration::from_secs(60);

/// Registers a throwaway user (open registration of the stand) and returns
/// its full user ID.
async fn register(
    http: &reqwest::Client,
    homeserver: &str,
    name: &str,
    password: &str,
) -> Result<String> {
    let body = serde_json::json!({
        "username": name,
        "password": password,
        "auth": {"type": "m.login.dummy"},
        "inhibit_login": true,
    });
    let response = http
        .post(format!(
            "{}/_matrix/client/v3/register",
            homeserver.trim_end_matches('/')
        ))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .with_context(|| format!("registering {name}"))?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    if !status.is_success() {
        bail!("registering {name} failed: {status} {text}");
    }
    let json: serde_json::Value =
        serde_json::from_str(&text).context("parsing the registration answer")?;
    json["user_id"]
        .as_str()
        .map(str::to_owned)
        .context("the registration answer has no user_id")
}

/// The bot as a child process; killed when dropped.
struct Bot {
    child: Child,
    log: std::path::PathBuf,
}

impl Bot {
    fn start(
        dir: &Path,
        homeserver: &str,
        user: &str,
        password: &str,
        server_name: &str,
        admin: &str,
    ) -> Result<Self> {
        let ffmpeg = support::ffmpeg();
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../canens-providers/tests/fake-yt-dlp.sh");
        let yt_dlp = dir.join("yt-dlp");
        std::os::unix::fs::symlink(script, &yt_dlp)?;
        std::fs::write(dir.join("env"), "FAKE_YTDLP_MODE=signin\n")?;
        let config = format!(
            r#"admins = ["{admin}"]

[matrix]
homeserver = "{homeserver}"
user = "{user}"

[http]
bind = "127.0.0.1:0"

[log]
level = "info,canens=debug,canens_voice=debug,canens_matrix=debug"

[invites]
allow_servers = ["{server_name}"]

[http_source]
allow_private_networks = true

[youtube]
enabled = true
program = "{yt_dlp}"
chromium = "{chromium}"

[audio]
ffmpeg = "{ffmpeg}"

[paths]
data = "{data}"
cache = "{cache}"
"#,
            yt_dlp = yt_dlp.display(),
            chromium = dir.join("no-chromium").display(),
            ffmpeg = ffmpeg.display(),
            data = dir.join("data").display(),
            cache = dir.join("cache").display(),
        );
        let config_path = dir.join("canens.toml");
        std::fs::write(&config_path, config)?;
        let log = dir.join("canens.log");
        let out = std::fs::File::create(&log)?;
        let child = Command::new(env!("CARGO_BIN_EXE_canens"))
            .arg("run")
            .arg("--config")
            .arg(&config_path)
            .env("CANENS_MATRIX__PASSWORD", password)
            .env("CANENS_MATRIX__STORE_PASSPHRASE", "e2e-store-passphrase")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(out.try_clone()?)
            .stderr(out)
            .kill_on_drop(true)
            .spawn()
            .context("starting canens")?;
        Ok(Self { child, log })
    }

    /// Fails when the bot has already exited.
    fn check_running(&mut self) -> Result<()> {
        if let Some(status) = self.child.try_wait()? {
            bail!("canens exited early: {status}");
        }
        Ok(())
    }

    fn print_log(&self) {
        let log = std::fs::read_to_string(&self.log).unwrap_or_default();
        eprintln!("--- canens log ---\n{log}\n--- end of canens log ---");
        if let Some(copy) = std::env::var_os("CANENS_E2E_LOG") {
            let _ = std::fs::write(copy, log);
        }
    }
}

fn suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{nanos:x}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the matrix-rust-rtc stand; set CANENS_E2E_HOMESERVER"]
async fn listener_hears_the_bot_in_an_encrypted_call() {
    let Some(homeserver) = std::env::var(HOMESERVER_ENV).ok().filter(|v| !v.is_empty()) else {
        eprintln!("skipping: {HOMESERVER_ENV} is not set");
        return;
    };
    // Both rustls backends are in the dependency tree, so none is picked by default.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let dir = tempfile::tempdir().unwrap();
    let mut bot: Option<Bot> = None;
    let outcome =
        match tokio::time::timeout(OVERALL, scenario(&homeserver, dir.path(), &mut bot)).await {
            Ok(outcome) => outcome,
            Err(_) => Err(anyhow::anyhow!("the scenario took longer than {OVERALL:?}")),
        };
    if let Err(err) = &outcome {
        eprintln!("e2e failed: {err:#}");
        if let Some(bot) = &bot {
            bot.print_log();
        }
    }
    drop(bot);
    outcome.unwrap();
}

async fn scenario(homeserver: &str, dir: &Path, bot_slot: &mut Option<Bot>) -> Result<()> {
    let http = reqwest::Client::builder().timeout(HTTP_TIMEOUT).build()?;
    let id = suffix();
    let (bot_name, bot_password) = (format!("bot-{id}"), format!("pw-{id}-bot"));
    let (listener_name, listener_password) =
        (format!("listener-{id}"), format!("pw-{id}-listener"));
    let bot_id = register(&http, homeserver, &bot_name, &bot_password).await?;
    let listener_id = register(&http, homeserver, &listener_name, &listener_password).await?;
    let bot_user = UserId::parse(&bot_id)?;
    let server_name = bot_user.server_name().to_string();

    // The bot reaches the tone from the host it runs on.
    let tone = support::serve().await;
    let tone_url = tone.url("/tone.wav");

    let listener = Listener::login(homeserver, &listener_name, &listener_password).await?;
    let room = listener.create_room(&bot_user).await?;

    let bot = bot_slot.insert(Bot::start(
        dir,
        homeserver,
        &bot_name,
        &bot_password,
        &server_name,
        &listener_id,
    )?);
    let joined = listener.wait_for_member(&room, &bot_user, BOT_JOIN);
    tokio::pin!(joined);
    loop {
        tokio::select! {
            result = &mut joined => break result?,
            () = tokio::time::sleep(Duration::from_secs(1)) => bot.check_running()?,
        }
    }

    // The room has no call: the bot starts its own, alone, and asks to be joined.
    let mut notices = listener.watch_notices(&room);
    listener.say(&room, &format!("!play {tone_url}")).await?;
    notices
        .wait_for("Join the call to listen.", BOT_CALL)
        .await?;
    let mut call = Call::join(&room).await?;
    let (member, who) = call.wait_for_stream().await?;
    ensure!(who == bot_user, "the stream is {who}, not the bot's");
    let heard = call.hear_tone(&member).await?;
    eprintln!("heard the tone: {heard:?}");
    ensure!(heard.is_tone(), "the audio is not the tone: {heard:?}");

    listener.say(&room, "!stop").await?;
    call.wait_until_gone(&member, LEAVE_WITHIN).await?;
    call.leave().await?;

    // The bot has no YouTube session, so the refused link makes it write to its admin.
    listener
        .say(&room, "!play https://youtu.be/exampleId01")
        .await?;
    let chat = listener.accept_invite(&bot_user, DIRECT_CHAT).await?;
    wait_for_notice(
        &chat,
        "YouTube asks the bot to sign in, so its tracks may not play. Send !login youtube here to sign in.",
        DIRECT_CHAT,
    )
    .await?;
    // The bot starts the browser only in a chat that it takes as private.
    listener.say(&chat, "!login youtube").await?;
    wait_for_notice(
        &chat,
        "cannot start the YouTube sign-in: starting Chromium: cannot start the browser",
        DIRECT_CHAT,
    )
    .await
}
