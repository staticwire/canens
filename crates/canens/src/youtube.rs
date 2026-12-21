// SPDX-License-Identifier: AGPL-3.0-or-later

//! `YouTube` sign-in through the HTTP server of the bot: a Chromium window shown on a page
//! under `/youtube/`, whose cookies go to the file the `YouTube` provider reads.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use tesserula::{SignIn, SignInConfig, SignInPage, SignedIn};
use tokio::sync::Mutex;
use tower::ServiceExt;

use crate::config::YoutubeConfig;

const PREFIX: &str = "/youtube";
/// Longest time the browser waits for the user to sign in.
const SIGN_IN_TIMEOUT: Duration = Duration::from_mins(15);

/// Running sign-in: the address of its page and the routes that serve it.
#[derive(Debug)]
struct Running {
    url: String,
    routes: Router,
}

/// Starts sign-ins and serves the page of the one that runs. One runs at a time.
#[derive(Debug, Clone)]
pub struct YoutubeSignIn {
    chromium: PathBuf,
    sandbox: bool,
    cookie_file: PathBuf,
    /// Address of the HTTP server as seen from the host, such as `http://127.0.0.1:23648`.
    base: String,
    running: Arc<Mutex<Option<Running>>>,
}

impl YoutubeSignIn {
    #[must_use]
    pub fn new(youtube: &YoutubeConfig, cookie_file: PathBuf, port: u16) -> Self {
        Self {
            chromium: youtube.chromium.clone(),
            sandbox: youtube.chromium_sandbox,
            cookie_file,
            base: format!("http://127.0.0.1:{port}"),
            running: Arc::default(),
        }
    }

    /// Routes under `/youtube/`; they answer 404 while no sign-in runs.
    pub fn router(&self) -> Router {
        Router::new()
            // `nest_service` hides its tail from `Path`; a `{*rest}` route would hand the page a
            // second path parameter.
            .nest_service(PREFIX, any(forward).with_state(self.clone()))
    }

    /// Starts Chromium and returns the address of the sign-in page, such as
    /// `http://127.0.0.1:23648/youtube/3f9c.../`. While a sign-in runs, returns the address of that one.
    pub async fn start(&self) -> Result<String> {
        let mut running = self.running.lock().await;
        if let Some(r) = running.as_ref() {
            return Ok(r.url.clone());
        }
        let dir = self
            .cookie_file
            .parent()
            .context("the cookie file has no parent directory")?;
        tokio::fs::create_dir_all(dir)
            .await
            .with_context(|| format!("creating {}", dir.display()))?;
        let mut config = SignInConfig::new(&self.chromium, dir);
        config.sandbox = self.sandbox;
        let sign_in = SignIn::start(config).await.context("starting Chromium")?;
        let page = SignInPage::new()?;
        let url = format!("{}{PREFIX}{}", self.base, page.path());
        *running = Some(Running {
            url: url.clone(),
            routes: page.router(&sign_in),
        });
        let this = self.clone();
        tokio::spawn(async move {
            let result = sign_in
                .finish_until(tokio::time::sleep(SIGN_IN_TIMEOUT))
                .await;
            *this.running.lock().await = None;
            match result {
                Ok(Some(signed_in)) => this.save(signed_in).await,
                Ok(None) => tracing::warn!("the YouTube sign-in timed out"),
                Err(e) => tracing::warn!(error = %e, "the YouTube sign-in failed"),
            }
        });
        Ok(url)
    }

    async fn save(&self, signed_in: SignedIn) {
        let file = self.cookie_file.clone();
        let count = signed_in.jar.len();
        match tokio::task::spawn_blocking(move || signed_in.jar.save(&file)).await {
            Ok(Ok(())) => tracing::info!(cookies = count, "saved the YouTube session"),
            Ok(Err(e)) => tracing::warn!(error = %e, "cannot write the YouTube cookies"),
            Err(e) => tracing::warn!(error = %e, "the cookie writer failed"),
        }
    }
}

async fn forward(State(s): State<YoutubeSignIn>, request: Request) -> Response {
    let routes = s.running.lock().await.as_ref().map(|r| r.routes.clone());
    match routes {
        Some(routes) => match routes.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        },
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;

    use super::*;

    #[tokio::test]
    async fn page_is_not_found_while_no_sign_in_runs() {
        let sign_in = YoutubeSignIn::new(
            &YoutubeConfig::default(),
            PathBuf::from("/nonexistent/cookies.txt"),
            23648,
        );
        let request = axum::http::Request::builder()
            .uri("/youtube/0123/")
            .body(Body::empty())
            .unwrap();
        let response = sign_in.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn page_gets_only_its_own_path_parameter() {
        let sign_in = YoutubeSignIn::new(
            &YoutubeConfig::default(),
            PathBuf::from("/nonexistent/cookies.txt"),
            23648,
        );
        let page = Router::new().route(
            "/{token}/",
            axum::routing::get(
                |axum::extract::Path(token): axum::extract::Path<String>| async move { token },
            ),
        );
        *sign_in.running.lock().await = Some(Running {
            url: String::new(),
            routes: page,
        });
        let request = axum::http::Request::builder()
            .uri("/youtube/0123/")
            .body(Body::empty())
            .unwrap();
        let response = sign_in.router().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64)
            .await
            .unwrap();
        assert_eq!(&body[..], b"0123");
    }
}
