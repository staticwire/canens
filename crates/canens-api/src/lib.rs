// SPDX-License-Identifier: AGPL-3.0-or-later

//! HTTP endpoints: liveness, readiness and Prometheus metrics.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::info::Info;
use prometheus_client::registry::Registry;

const OPENMETRICS_CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";

/// Shared readiness flag. Cloning is cheap and all clones observe the same state.
#[derive(Debug, Clone, Default)]
pub struct Health {
    ready: Arc<AtomicBool>,
}

impl Health {
    /// Marks the service as ready (or not ready) to serve.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }
}

/// Metrics registry exposed on `/metrics`.
#[derive(Debug, Clone)]
pub struct Metrics {
    registry: Arc<Registry>,
    active_calls: Gauge,
    queued_entries: Gauge,
    provider_errors: Family<Vec<(String, String)>, Counter>,
    track_failures: Counter,
    actor_restarts: Counter,
    youtube_signed_in: Gauge,
    youtube_session_checks: Family<Vec<(String, String)>, Counter>,
}

impl Metrics {
    /// Builds a registry containing `canens_build_info{version}` = 1.
    #[must_use]
    pub fn new(version: &str) -> Self {
        let mut registry = Registry::default();
        registry.register(
            "canens_build",
            "Build information",
            Info::new(vec![("version".to_owned(), version.to_owned())]),
        );
        let active_calls = Gauge::default();
        registry.register(
            "canens_active_calls",
            "Calls the bot is in",
            active_calls.clone(),
        );
        let queued_entries = Gauge::default();
        registry.register(
            "canens_queued_entries",
            "Entries in room queues, including the current track",
            queued_entries.clone(),
        );
        let provider_errors = Family::<Vec<(String, String)>, Counter>::default();
        registry.register(
            "canens_provider_errors",
            "Errors of link providers",
            provider_errors.clone(),
        );
        let track_failures = Counter::default();
        registry.register(
            "canens_track_failures",
            "Tracks that could not be played",
            track_failures.clone(),
        );
        let actor_restarts = Counter::default();
        registry.register(
            "canens_actor_restarts",
            "Room actors restarted after a crash",
            actor_restarts.clone(),
        );
        let youtube_signed_in = Gauge::default();
        registry.register(
            "canens_youtube_signed_in",
            "Whether the last conclusive check found the YouTube session alive",
            youtube_signed_in.clone(),
        );
        let youtube_session_checks = Family::<Vec<(String, String)>, Counter>::default();
        registry.register(
            "canens_youtube_session_checks",
            "Checks of the YouTube session",
            youtube_session_checks.clone(),
        );
        Self {
            registry: Arc::new(registry),
            active_calls,
            queued_entries,
            provider_errors,
            track_failures,
            actor_restarts,
            youtube_signed_in,
            youtube_session_checks,
        }
    }

    /// Gauge of calls the bot is in; the binary updates it.
    #[must_use]
    pub fn active_calls(&self) -> Gauge {
        self.active_calls.clone()
    }

    /// Gauge of entries waiting in all room queues.
    #[must_use]
    pub fn queued_entries(&self) -> Gauge {
        self.queued_entries.clone()
    }

    /// Counter of errors of one `kind` from `provider` (labels `provider` and
    /// `kind`).
    #[must_use]
    pub fn provider_errors(&self, provider: &str, kind: &str) -> Counter {
        self.provider_errors
            .get_or_create(&vec![
                ("provider".to_owned(), provider.to_owned()),
                ("kind".to_owned(), kind.to_owned()),
            ])
            .clone()
    }

    /// Counter of tracks that could not be played.
    #[must_use]
    pub fn track_failures(&self) -> Counter {
        self.track_failures.clone()
    }

    /// Counter of room actors restarted after a crash.
    #[must_use]
    pub fn actor_restarts(&self) -> Counter {
        self.actor_restarts.clone()
    }

    /// Gauge that is 1 while the `YouTube` session is alive.
    #[must_use]
    pub fn youtube_signed_in(&self) -> Gauge {
        self.youtube_signed_in.clone()
    }

    /// Counter of checks of the `YouTube` session that ended with `result` (label `result`).
    #[must_use]
    pub fn youtube_session_checks(&self, result: &str) -> Counter {
        self.youtube_session_checks
            .get_or_create(&vec![("result".to_owned(), result.to_owned())])
            .clone()
    }

    fn render(&self) -> Option<String> {
        let mut out = String::new();
        encode(&mut out, &self.registry).ok()?;
        Some(out)
    }
}

#[derive(Debug, Clone)]
struct AppState {
    health: Health,
    metrics: Metrics,
}

/// Builds the router with `/healthz`, `/readyz` and `/metrics`.
pub fn router(health: Health, metrics: Metrics) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_handler))
        .with_state(AppState { health, metrics })
}

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.health.is_ready() {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    match state.metrics.render() {
        Some(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, OPENMETRICS_CONTENT_TYPE)],
            body,
        )
            .into_response(),
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
