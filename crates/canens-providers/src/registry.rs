// SPDX-License-Identifier: AGPL-3.0-or-later

//! Ordered provider registry with panic isolation and health tracking.

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use canens_core::{StreamSpec, TrackRef, bounded_text};
use tokio::task::{JoinError, JoinHandle};
use url::Url;

use crate::{Item, Provider, ProviderError, ProviderHealth, ResolveLimits, Resolved};

const CRASHED: &str = "provider crashed";

type Observer = Box<dyn Fn(&'static str, &ProviderError) + Send + Sync>;

/// Providers in priority order plus the set of providers that crashed and
/// have not succeeded since.
pub struct Registry {
    providers: Vec<Arc<dyn Provider>>,
    crashed: Mutex<HashSet<&'static str>>,
    observer: Option<Observer>,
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
            observer: None,
        }
    }

    /// Calls `observer` with the provider ID and the error of every failed
    /// [`Self::resolve`], [`Self::stream`] and [`Self::search`] that reached a
    /// provider. Providers that cannot search report nothing.
    #[must_use]
    pub fn with_observer(
        mut self,
        observer: impl Fn(&'static str, &ProviderError) + Send + Sync + 'static,
    ) -> Self {
        self.observer = Some(Box::new(observer));
        self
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
        let result = isolated(async move { provider.resolve(&input, &limits).await }).await;
        self.settle(id, result).map(bounded)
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
        let result = isolated(async move { provider.stream(&track).await }).await;
        self.settle(id, result)
    }

    /// Searches with the first provider that supports it.
    pub async fn search(&self, query: &str, limit: usize) -> Result<Vec<TrackRef>, ProviderError> {
        for provider in &self.providers {
            let id = provider.id();
            let provider = Arc::clone(provider);
            let query = query.to_owned();
            let result = isolated(async move { provider.search(&query, limit).await }).await;
            if !matches!(result, Ok(Err(ProviderError::Unsupported))) {
                let found = self.settle(id, result)?;
                return Ok(found.into_iter().map(TrackRef::bounded).collect());
            }
        }
        Err(ProviderError::Unsupported)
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
                if let Ok(health) = isolated(async move { p.health().await }).await {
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
        result: Result<Result<T, ProviderError>, JoinError>,
    ) -> Result<T, ProviderError> {
        let result = match result {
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
        };
        if let (Err(error), Some(observer)) = (&result, &self.observer) {
            observer(id, error);
        }
        result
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

/// Runs `call` as its own task, so a panic in a provider surfaces as a
/// [`JoinError`] instead of unwinding into the caller. The task is aborted
/// when the returned future is dropped, so a cancelled caller does not leave
/// the provider (and any process it started) running.
fn isolated<T: Send + 'static>(call: impl Future<Output = T> + Send + 'static) -> AbortOnDrop<T> {
    AbortOnDrop(tokio::spawn(call))
}

/// Cuts the texts of a result, which come from foreign pages.
fn bounded(resolved: Resolved) -> Resolved {
    let item = |item| match item {
        Item::Ready(track) => Item::Ready(track.bounded()),
        Item::Unresolved {
            title,
            artist,
            duration,
        } => Item::Unresolved {
            title: bounded_text(title),
            artist: artist.map(bounded_text),
            duration,
        },
    };
    Resolved {
        title: resolved.title.map(bounded_text),
        items: resolved.items.into_iter().map(item).collect(),
        ..resolved
    }
}

/// A task handle that aborts the task when dropped.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        // Aborting a finished task does nothing.
        self.0.abort();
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

    /// Answers every call with a track whose texts are far too long.
    struct Wordy;

    impl Wordy {
        fn track() -> TrackRef {
            let long = "\u{436}".repeat(100_000);
            TrackRef {
                title: Some(long.clone()),
                artist: Some(long.clone()),
                original_url: Some(format!("https://example.org/{long}")),
                ..track(Source::Http)
            }
        }
    }

    #[async_trait]
    impl Provider for Wordy {
        fn id(&self) -> &'static str {
            "http"
        }
        fn matches(&self, _: &Url) -> bool {
            true
        }
        async fn resolve(&self, _: &Url, _: &ResolveLimits) -> Result<Resolved, ProviderError> {
            let track = Self::track();
            Ok(Resolved {
                title: track.title.clone(),
                items: vec![
                    Item::Ready(track.clone()),
                    Item::Unresolved {
                        title: track.title.unwrap_or_default(),
                        artist: track.artist,
                        duration: None,
                    },
                ],
                skipped_too_long: 1,
                truncated: 2,
            })
        }
        async fn stream(&self, _: &TrackRef) -> Result<StreamSpec, ProviderError> {
            Err(ProviderError::Unsupported)
        }
        async fn health(&self) -> ProviderHealth {
            ProviderHealth::Healthy
        }
        async fn search(&self, _: &str, _: usize) -> Result<Vec<TrackRef>, ProviderError> {
            Ok(vec![Self::track()])
        }
    }

    #[tokio::test]
    async fn texts_of_every_result_are_cut() {
        let reg = Registry::new(vec![Arc::new(Wordy)]);
        let cut = "\u{436}".repeat(500);
        let wanted = TrackRef {
            title: Some(cut.clone()),
            artist: Some(cut.clone()),
            ..track(Source::Http)
        };
        let resolved = reg
            .resolve(&url("https://example.org/"), &limits())
            .await
            .unwrap();
        let expected = Resolved {
            title: Some(cut.clone()),
            items: vec![
                Item::Ready(wanted.clone()),
                Item::Unresolved {
                    title: cut.clone(),
                    artist: Some(cut),
                    duration: None,
                },
            ],
            skipped_too_long: 1,
            truncated: 2,
        };
        assert_eq!(resolved, expected);
        assert_eq!(reg.search("a", 5).await.unwrap(), [wanted]);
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

    /// Fails every call with its error.
    struct Failing(ProviderError);

    #[async_trait]
    impl Provider for Failing {
        fn id(&self) -> &'static str {
            "http"
        }
        fn matches(&self, input: &Url) -> bool {
            input.host_str() == Some("failing.example.org")
        }
        async fn resolve(&self, _: &Url, _: &ResolveLimits) -> Result<Resolved, ProviderError> {
            Err(self.0.clone())
        }
        async fn stream(&self, _: &TrackRef) -> Result<StreamSpec, ProviderError> {
            Err(self.0.clone())
        }
        async fn health(&self) -> ProviderHealth {
            ProviderHealth::Healthy
        }
        async fn search(&self, _: &str, _: usize) -> Result<Vec<TrackRef>, ProviderError> {
            Err(self.0.clone())
        }
    }

    /// Finds one track named after the call, or panics.
    struct Searching {
        panic: bool,
    }

    #[async_trait]
    impl Provider for Searching {
        fn id(&self) -> &'static str {
            "youtube"
        }
        fn matches(&self, _: &Url) -> bool {
            false
        }
        async fn resolve(&self, _: &Url, _: &ResolveLimits) -> Result<Resolved, ProviderError> {
            Err(ProviderError::Unsupported)
        }
        async fn stream(&self, _: &TrackRef) -> Result<StreamSpec, ProviderError> {
            Err(ProviderError::Unsupported)
        }
        async fn health(&self) -> ProviderHealth {
            ProviderHealth::Healthy
        }
        async fn search(&self, query: &str, limit: usize) -> Result<Vec<TrackRef>, ProviderError> {
            assert!(!self.panic, "boom");
            Ok(vec![TrackRef {
                locator: format!("{query} {limit}"),
                ..track(Source::Youtube)
            }])
        }
    }

    type Reports = Arc<Mutex<Vec<(&'static str, ProviderError)>>>;

    fn observed(providers: Vec<Arc<dyn Provider>>) -> (Registry, Reports) {
        let reports = Reports::default();
        let seen = Arc::clone(&reports);
        let reg = Registry::new(providers)
            .with_observer(move |id, error| seen.lock().unwrap().push((id, error.clone())));
        (reg, reports)
    }

    #[tokio::test]
    async fn failed_calls_are_reported_once() {
        let (reg, reports) = observed(vec![Arc::new(Failing(ProviderError::Timeout))]);

        let err = reg
            .resolve(&url("https://failing.example.org/"), &limits())
            .await
            .unwrap_err();
        assert_eq!(err, ProviderError::Timeout);
        assert_eq!(*reports.lock().unwrap(), [("http", ProviderError::Timeout)]);

        reports.lock().unwrap().clear();
        let err = reg.stream(&track(Source::Http)).await.unwrap_err();
        assert_eq!(err, ProviderError::Timeout);
        assert_eq!(*reports.lock().unwrap(), [("http", ProviderError::Timeout)]);
    }

    #[tokio::test]
    async fn panic_is_reported_as_internal() {
        let bad = Fake::new("youtube", "bad.example.org");
        bad.panic.store(true, Ordering::SeqCst);
        let (reg, reports) = observed(vec![bad]);

        reg.resolve(&url("https://bad.example.org/"), &limits())
            .await
            .unwrap_err();
        let reports = reports.lock().unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!((reports[0].0, reports[0].1.kind()), ("youtube", "internal"));
    }

    #[tokio::test]
    async fn aborted_task_is_reported_as_internal() {
        let (reg, reports) = observed(Vec::new());
        let call = tokio::spawn(std::future::pending::<Result<(), ProviderError>>());
        call.abort();

        let err = reg.settle("http", call.await).unwrap_err();
        assert_eq!(err.kind(), "internal");
        assert_eq!(*reports.lock().unwrap(), [("http", err)]);
    }

    #[tokio::test]
    async fn calls_without_a_provider_error_are_not_reported() {
        let (reg, reports) = observed(vec![Fake::new("http", "good.example.org")]);

        reg.resolve(&url("https://good.example.org/"), &limits())
            .await
            .unwrap();
        reg.stream(&track(Source::Http)).await.unwrap();
        reg.resolve(&url("https://unhandled.example.org/"), &limits())
            .await
            .unwrap_err();
        reg.stream(&track(Source::Youtube)).await.unwrap_err();
        assert_eq!(*reports.lock().unwrap(), []);
    }

    #[tokio::test]
    async fn search_skips_a_provider_that_cannot_search() {
        let cannot = Fake::new("http", "bad.example.org");
        cannot.panic.store(true, Ordering::SeqCst);
        let (reg, reports) = observed(vec![cannot, Arc::new(Searching { panic: false })]);
        reg.resolve(&url("https://bad.example.org/"), &limits())
            .await
            .unwrap_err();
        reports.lock().unwrap().clear();

        let found = reg.search("a song", 5).await.unwrap();
        let locators: Vec<&str> = found.iter().map(|t| t.locator.as_str()).collect();
        assert_eq!(locators, ["a song 5"]);
        assert_eq!(*reports.lock().unwrap(), []);
        let health = reg.health().await;
        assert!(
            matches!(health[0], ("http", ProviderHealth::Unhealthy(_))),
            "{health:?}"
        );
        assert_eq!(health[1], ("youtube", ProviderHealth::Healthy));
    }

    #[tokio::test]
    async fn search_ends_with_the_error_of_the_first_provider_that_searches() {
        let (reg, reports) = observed(vec![
            Arc::new(Failing(ProviderError::SignInRequired)),
            Arc::new(Searching { panic: false }),
        ]);

        let err = reg.search("a song", 5).await.unwrap_err();
        assert_eq!(err, ProviderError::SignInRequired);
        assert_eq!(*reports.lock().unwrap(), [("http", err)]);
    }

    #[tokio::test]
    async fn search_without_a_provider_for_it_is_unsupported() {
        for providers in [
            Vec::new(),
            vec![Fake::new("http", "example.org") as Arc<dyn Provider>],
        ] {
            let (reg, reports) = observed(providers);
            let err = reg.search("a song", 5).await.unwrap_err();
            assert_eq!(err, ProviderError::Unsupported);
            assert_eq!(*reports.lock().unwrap(), []);
        }
    }

    #[tokio::test]
    async fn panic_in_a_search_is_contained() {
        let (reg, reports) = observed(vec![Arc::new(Searching { panic: true })]);

        let err = reg.search("a song", 5).await.unwrap_err();
        assert_eq!(err, ProviderError::Internal(CRASHED.to_owned()));
        assert_eq!(*reports.lock().unwrap(), [("youtube", err)]);
        let health = reg.health().await;
        assert!(
            matches!(health[0], ("youtube", ProviderHealth::Unhealthy(_))),
            "{health:?}"
        );
    }

    /// Never finishes a call; records when one starts and when it is dropped.
    #[derive(Default)]
    struct Slow {
        started: tokio::sync::Notify,
        dropped: Arc<AtomicBool>,
    }

    /// Sets its flag when dropped.
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl Slow {
        async fn hang<T>(&self) -> T {
            let _flag = DropFlag(Arc::clone(&self.dropped));
            self.started.notify_one();
            std::future::pending().await
        }
    }

    #[async_trait]
    impl Provider for Slow {
        fn id(&self) -> &'static str {
            "http"
        }
        fn matches(&self, _: &Url) -> bool {
            true
        }
        async fn resolve(&self, _: &Url, _: &ResolveLimits) -> Result<Resolved, ProviderError> {
            self.hang().await
        }
        async fn stream(&self, _: &TrackRef) -> Result<StreamSpec, ProviderError> {
            self.hang().await
        }
        async fn health(&self) -> ProviderHealth {
            self.hang().await
        }
    }

    async fn assert_cancelled(slow: &Slow) {
        let cancelled = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !slow.dropped.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(cancelled.is_ok(), "the provider call still runs");
    }

    #[tokio::test]
    async fn dropping_a_call_cancels_the_provider() {
        let slow = Arc::new(Slow::default());
        let (reg, reports) = observed(vec![slow.clone()]);
        let input = url("https://example.org/");

        let limits = limits();
        let call = reg.resolve(&input, &limits);
        tokio::select! {
            _ = call => panic!("the call finished"),
            () = slow.started.notified() => {}
        }
        assert_cancelled(&slow).await;

        slow.dropped.store(false, Ordering::SeqCst);
        let track = track(Source::Http);
        let call = reg.stream(&track);
        tokio::select! {
            _ = call => panic!("the call finished"),
            () = slow.started.notified() => {}
        }
        assert_cancelled(&slow).await;

        slow.dropped.store(false, Ordering::SeqCst);
        let call = reg.health();
        tokio::select! {
            _ = call => panic!("the call finished"),
            () = slow.started.notified() => {}
        }
        assert_cancelled(&slow).await;
        assert_eq!(*reports.lock().unwrap(), []);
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
