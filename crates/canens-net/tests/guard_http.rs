// SPDX-License-Identifier: AGPL-3.0-or-later

//! End-to-end behavior of the guarded client against a local server.

#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::Router;
use axum::response::Redirect;
use axum::routing::get;
use canens_net::{NetError, NetPolicy, classify, client};

async fn serve() -> (SocketAddr, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let loop_counter = Arc::clone(&hits);
    let app = Router::new()
        .route(
            "/ok",
            get(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                async { "ok" }
            }),
        )
        .route(
            "/loop",
            get(move || {
                loop_counter.fetch_add(1, Ordering::SeqCst);
                async { Redirect::temporary("/loop") }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, hits)
}

#[allow(clippy::needless_pass_by_value)]
fn u(s: String) -> url::Url {
    url::Url::parse(&s).unwrap()
}

fn lax() -> NetPolicy {
    NetPolicy {
        allow_private_networks: true,
        ..NetPolicy::default()
    }
}

#[tokio::test]
async fn ip_literal_loopback_is_denied_by_default() {
    let (addr, hits) = serve().await;
    let policy = NetPolicy::default();
    let c = client(&policy).unwrap();
    let url = url::Url::parse(&format!("http://{addr}/ok")).unwrap();
    let err = c.get(&url).unwrap_err();
    assert!(matches!(err, NetError::Forbidden));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "server must not see a request"
    );
}

#[tokio::test]
async fn hostname_resolving_to_loopback_is_denied_by_default() {
    let (addr, hits) = serve().await;
    let c = client(&NetPolicy::default()).unwrap();
    let err = c
        .get(&u(format!("http://localhost:{}/ok", addr.port())))
        .unwrap()
        .send()
        .await
        .unwrap_err();
    assert!(matches!(classify(err), NetError::Forbidden));
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "server must not see a request"
    );
}

#[tokio::test]
async fn loopback_is_reachable_when_private_networks_allowed() {
    let (addr, hits) = serve().await;
    let c = client(&lax()).unwrap();
    for host in ["127.0.0.1", "localhost"] {
        let body = c
            .get(&u(format!("http://{host}:{}/ok", addr.port())))
            .unwrap()
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, "ok");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn redirect_loop_stops_at_max_redirects() {
    let (addr, hits) = serve().await;
    let policy = NetPolicy {
        max_redirects: 2,
        ..lax()
    };
    let c = client(&policy).unwrap();
    let err = c
        .get(&u(format!("http://127.0.0.1:{}/loop", addr.port())))
        .unwrap()
        .send()
        .await
        .unwrap_err();
    assert!(matches!(classify(err), NetError::TooManyRedirects));
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn error_text_does_not_leak_url() {
    let (addr, _hits) = serve().await;
    let c = client(&NetPolicy::default()).unwrap();
    let err = c
        .get(&u(format!(
            "http://localhost:{}/ok?token=SECRET",
            addr.port()
        )))
        .unwrap()
        .send()
        .await
        .unwrap_err();
    let e = classify(err);
    let mut text = e.to_string();
    let mut src = std::error::Error::source(&e);
    while let Some(s) = src {
        text.push_str(&s.to_string());
        src = s.source();
    }
    assert!(
        !text.contains("SECRET") && !text.contains("localhost"),
        "{text}"
    );
}

#[tokio::test]
async fn get_rejects_non_http_scheme() {
    let c = client(&NetPolicy::default()).unwrap();
    let err = c.get(&u("ftp://example.org/a".to_string())).unwrap_err();
    assert!(matches!(err, NetError::Scheme));
}

#[test]
fn debug_output_is_safe_and_policy_is_exposed() {
    let policy = NetPolicy::default();
    let c = client(&policy).unwrap();
    assert_eq!(c.policy(), &policy);
    let text = format!("{c:?}");
    assert!(text.contains("GuardedClient"), "{text}");
}
