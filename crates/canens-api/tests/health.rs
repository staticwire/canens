// SPDX-License-Identifier: AGPL-3.0-or-later

//! Integration tests.

#![allow(clippy::unwrap_used)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use canens_api::{Health, Metrics, router};
use http_body_util::BodyExt;
use tower::ServiceExt;

async fn get(app: axum::Router, path: &str) -> (StatusCode, String, Option<String>) {
    let res = app
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let ct = res
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_owned());
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap(), ct)
}

#[tokio::test]
async fn healthz_ok() {
    let app = router(Health::default(), Metrics::new("1.2.3"));
    let (status, body, _) = get(app, "/healthz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "ok");
}

#[tokio::test]
async fn readyz_503_until_ready_then_200() {
    let health = Health::default();
    let app = router(health.clone(), Metrics::new("1.2.3"));
    let (status, body, _) = get(app.clone(), "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body, "not ready");
    health.set_ready(true);
    let (status, body, _) = get(app, "/readyz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "ready");
}

#[tokio::test]
async fn metrics_contains_build_info() {
    let app = router(Health::default(), Metrics::new("1.2.3"));
    let (status, body, ct) = get(app, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        ct.as_deref(),
        Some("application/openmetrics-text; version=1.0.0; charset=utf-8")
    );
    assert!(
        body.contains("canens_build_info{version=\"1.2.3\"} 1"),
        "{body}"
    );
}

#[tokio::test]
async fn metrics_render_new_series() {
    let metrics = Metrics::new("1.2.3");
    metrics.active_calls().inc();
    metrics.queued_entries().inc_by(3);
    metrics.provider_errors("youtube", "timeout").inc();
    metrics.track_failures().inc();
    metrics.actor_restarts().inc();
    metrics.youtube_signed_in().set(1);
    metrics.youtube_session_checks("alive").inc();
    let (status, body, _) = get(router(Health::default(), metrics), "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    for series in [
        "canens_active_calls 1",
        "canens_queued_entries 3",
        "canens_provider_errors_total{provider=\"youtube\",kind=\"timeout\"} 1",
        "canens_track_failures_total 1",
        "canens_actor_restarts_total 1",
        "canens_youtube_signed_in 1",
        "canens_youtube_session_checks_total{result=\"alive\"} 1",
    ] {
        assert!(body.contains(series), "missing {series}: {body}");
    }
}
