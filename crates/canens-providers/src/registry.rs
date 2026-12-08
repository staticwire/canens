// SPDX-License-Identifier: AGPL-3.0-or-later

//! Ordered provider registry with panic isolation and health tracking.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use canens_core::{StreamSpec, TrackRef};
use url::Url;

use crate::{Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved};

const CRASHED: &str = "provider crashed";

/// Providers in priority order plus the set of providers that crashed and
/// have not succeeded since.
pub struct Registry {
    providers: Vec<Arc<dyn Provider>>,
    crashed: Mutex<HashSet<&'static str>>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ids: Vec<&'static str> = self.providers.iter().map(|p| p.id()).collect();
        f.debug_struct("Registry")
            .field("providers", &ids)
            .finish_non_exhaustive()
    }
}

impl Registry {
    /// Creates a registry; earlier providers have higher priority.
    #[must_use]
    pub fn new(providers: Vec<Arc<dyn Provider>>) -> Self {
        Self {
            providers,
            crashed: Mutex::new(HashSet::new()),
        }
    }

    /// Returns the first provider that matches the URL.
    #[must_use]
    pub fn find(&self, input: &Url) -> Option<Arc<dyn Provider>> {
        self.providers.iter().find(|p| p.matches(input)).cloned()
    }

    /// Resolves a URL with the first matching provider.
    pub async fn resolve(
        &self,
        input: &Url,
        limits: &ResolveLimits,
    ) -> Result<Resolved, ProviderError> {
        let provider = self.find(input).ok_or(ProviderError::Unsupported)?;
        let id = provider.id();
        let (input, limits) = (input.clone(), limits.clone());
        let result = tokio::spawn(async move { provider.resolve(&input, &limits).await }).await;
        self.settle(id, result)
    }

    /// Returns the stream of a track using the provider for its source.
    pub async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, ProviderError> {
        let wanted = track.source.as_str();
        let provider = self
            .providers
            .iter()
            .find(|p| p.id() == wanted)
            .cloned()
            .ok_or(ProviderError::Unsupported)?;
        let id = provider.id();
        let track = track.clone();
        let result = tokio::spawn(async move { provider.stream(&track).await }).await;
        self.settle(id, result)
    }

    /// Reports the health of every provider, in priority order.
    pub async fn health(&self) -> Vec<(&'static str, ProviderHealth)> {
        let mut report = Vec::with_capacity(self.providers.len());
        for provider in &self.providers {
            let id = provider.id();
            let health = if self.is_crashed(id) {
                ProviderHealth::Unhealthy(CRASHED.to_owned())
            } else {
                let p = Arc::clone(provider);
                if let Ok(health) = tokio::spawn(async move { p.health().await }).await {
                    health
                } else {
                    self.set_crashed(id, true);
                    ProviderHealth::Unhealthy(CRASHED.to_owned())
                }
            };
            report.push((id, health));
        }
        report
    }

    fn settle<T>(
        &self,
        id: &'static str,
        result: Result<Result<T, ProviderError>, tokio::task::JoinError>,
    ) -> Result<T, ProviderError> {
        match result {
            Ok(inner) => {
                if inner.is_ok() {
                    self.set_crashed(id, false);
                }
                inner
            }
            Err(error) if error.is_panic() => {
                self.set_crashed(id, true);
                Err(ProviderError::Internal(CRASHED.to_owned()))
            }
            Err(_) => Err(ProviderError::Internal(
                "provider task cancelled".to_owned(),
            )),
        }
    }

    fn is_crashed(&self, id: &'static str) -> bool {
        self.crashed.lock().map_or(true, |set| set.contains(id))
    }

    fn set_crashed(&self, id: &'static str, crashed: bool) {
        // A poisoned lock still holds a valid set.
        let mut set = self
            .crashed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if crashed {
            set.insert(id);
        } else {
            set.remove(id);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use canens_core::{Source, StreamInput};

    use super::*;

    struct Fake {
        id: &'static str,
        host: &'static str,
        panic: AtomicBool,
    }

    impl Fake {
        fn new(id: &'static str, host: &'static str) -> Arc<Self> {
            Arc::new(Self {
                id,
                host,
                panic: AtomicBool::new(false),
            })
        }
    }

    #[async_trait]
    impl Provider for Fake {
        fn id(&self) -> &'static str {
            self.id
        }
        fn matches(&self, input: &Url) -> bool {
            input.host_str() == Some(self.host)
        }
        async fn resolve(&self, _: &Url, _: &ResolveLimits) -> Result<Resolved, ProviderError> {
            assert!(!self.panic.load(Ordering::SeqCst), "boom");
            Ok(Resolved {
                title: Some(self.id.to_owned()),
                items: Vec::new(),
                skipped_too_long: 0,
                truncated: 0,
            })
        }
        async fn stream(&self, _: &TrackRef) -> Result<StreamSpec, ProviderError> {
            Ok(StreamSpec {
                input: StreamInput::Fetched {
                    url: self.id.to_owned(),
                    icy: false,
                },
                live: false,
                seekable: false,
            })
        }
        async fn health(&self) -> ProviderHealth {
            ProviderHealth::Healthy
        }
    }

    fn limits() -> ResolveLimits {
        ResolveLimits {
            max_tracks: 10,
            max_track_duration: None,
        }
    }

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    fn track(source: Source) -> TrackRef {
        TrackRef {
            source,
            locator: "x".to_owned(),
            title: None,
            artist: None,
            duration: None,
            is_live: false,
            original_url: None,
        }
    }

    #[tokio::test]
    async fn first_matching_provider_wins() {
        let reg = Registry::new(vec![
            Fake::new("youtube", "example.org"),
            Fake::new("http", "example.org"),
        ]);
        let got = reg
            .resolve(&url("https://example.org/a"), &limits())
            .await
            .unwrap();
        assert_eq!(got.title.as_deref(), Some("youtube"));
    }

    #[tokio::test]
    async fn no_matching_provider_is_unsupported() {
        let reg = Registry::new(vec![Fake::new("http", "example.org")]);
        let err = reg
            .resolve(&url("https://example.com/"), &limits())
            .await
            .unwrap_err();
        assert_eq!(err, ProviderError::Unsupported);
    }

    #[tokio::test]
    async fn panic_is_contained_and_marks_unhealthy_until_success() {
        let bad = Fake::new("youtube", "bad.example.org");
        let good = Fake::new("http", "good.example.org");
        let reg = Registry::new(vec![bad.clone(), good]);
        bad.panic.store(true, Ordering::SeqCst);

        let err = reg
            .resolve(&url("https://bad.example.org/"), &limits())
            .await
            .unwrap_err();
        assert_eq!(err, ProviderError::Internal("provider crashed".to_owned()));
        let health = reg.health().await;
        assert!(matches!(
            health[0],
            ("youtube", ProviderHealth::Unhealthy(_))
        ));
        assert_eq!(health[1], ("http", ProviderHealth::Healthy));

        assert!(
            reg.resolve(&url("https://good.example.org/"), &limits())
                .await
                .is_ok()
        );

        bad.panic.store(false, Ordering::SeqCst);
        assert!(
            reg.resolve(&url("https://bad.example.org/"), &limits())
                .await
                .is_ok()
        );
        assert_eq!(reg.health().await[0], ("youtube", ProviderHealth::Healthy));
    }

    #[tokio::test]
    async fn stream_selects_provider_by_source() {
        let reg = Registry::new(vec![
            Fake::new("youtube", "a.example.org"),
            Fake::new("http", "b.example.org"),
        ]);
        let spec = reg.stream(&track(Source::Http)).await.unwrap();
        assert!(matches!(spec.input, StreamInput::Fetched { ref url, .. } if url == "http"));
        let err = reg
            .stream(&track(Source::OpenSubsonic {
                server: "s".to_owned(),
            }))
            .await
            .unwrap_err();
        assert_eq!(err, ProviderError::Unsupported);
    }
}
