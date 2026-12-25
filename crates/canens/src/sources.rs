// SPDX-License-Identifier: AGPL-3.0-or-later

//! Wiring of the configured audio sources: the provider registry, the
//! decoder settings and the stream source the playback driver uses.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use canens_api::Metrics;
use canens_audio::{DEFAULT_PREFETCH_TTL, DriverConfig, FfmpegConfig, StreamSource, Timeouts};
use canens_core::{StreamSpec, TrackRef};
use canens_net::NetPolicy;
use canens_providers::youtube::{Youtube, YoutubeOptions};
use canens_providers::{Bandcamp, Http, Provider, ProviderError, Registry, ResolveLimits};

use crate::config::SourcesConfig;
use crate::youtube_session::SessionSignal;

/// Time limit for resolving a direct HTTP link (headers, or a playlist
/// file and the station it names) and for reading a Bandcamp page.
pub const HTTP_RESOLVE_TIMEOUT: Duration = Duration::from_secs(15);
/// Time between SIGTERM and SIGKILL when a decoder is stopped.
pub const KILL_GRACE: Duration = Duration::from_secs(2);

/// `YouTube` cookie file under the data directory.
#[must_use]
pub fn youtube_cookie_file(cfg: &SourcesConfig) -> PathBuf {
    cfg.paths.data.join("youtube").join("cookies.txt")
}

/// Network policy for user-supplied links.
#[must_use]
pub fn net_policy(cfg: &SourcesConfig) -> NetPolicy {
    NetPolicy {
        allow_private_networks: cfg.http_source.allow_private_networks,
        ..NetPolicy::default()
    }
}

/// Builds the registry of the enabled providers, in priority order:
/// `youtube`, `bandcamp`, then `http`, which matches any remaining http(s)
/// link.
#[must_use]
pub fn registry(cfg: &SourcesConfig) -> Registry {
    let mut providers: Vec<Arc<dyn Provider>> = Vec::new();
    if cfg.youtube.enabled {
        let yt = &cfg.youtube;
        providers.push(Arc::new(Youtube::new(YoutubeOptions {
            program: yt.program.clone(),
            cookies: yt.cookies.as_ref().map(|s| s.expose().to_owned()),
            cookie_file: Some(youtube_cookie_file(cfg)),
            po_token: yt.po_token.as_ref().map(|s| s.expose().to_owned()),
            resolve_timeout: yt.resolve_timeout,
            stream_timeout: yt.stream_timeout,
        })));
    }
    if cfg.bandcamp.enabled {
        providers.push(Arc::new(bandcamp(cfg)));
    }
    if cfg.http_source.enabled {
        providers.push(Arc::new(Http::new(net_policy(cfg), HTTP_RESOLVE_TIMEOUT)));
    }
    Registry::new(providers)
}

/// The site is public, so `allow_private_networks` is for other links only.
fn bandcamp(cfg: &SourcesConfig) -> Bandcamp {
    let policy = NetPolicy {
        allow_private_networks: false,
        ..net_policy(cfg)
    };
    Bandcamp::new(policy, HTTP_RESOLVE_TIMEOUT)
}

/// Builds the [`registry`] whose provider errors count in `metrics` and whose `YouTube` sign-in
/// errors reach `session`.
#[must_use]
pub fn counted_registry(
    cfg: &SourcesConfig,
    metrics: &Metrics,
    session: SessionSignal,
) -> Registry {
    let metrics = metrics.clone();
    registry(cfg).with_observer(move |provider, error| {
        metrics.provider_errors(provider, error.kind()).inc();
        if provider == "youtube" && matches!(error, ProviderError::SignInRequired) {
            session.sign_in_error();
        }
    })
}

/// Limits applied when resolving a link.
#[must_use]
pub fn resolve_limits(cfg: &SourcesConfig) -> ResolveLimits {
    ResolveLimits {
        max_tracks: cfg.limits.max_from_playlist,
        max_track_duration: cfg.limits.max_track_duration,
    }
}

/// Settings of the playback driver.
#[must_use]
pub fn driver_config(cfg: &SourcesConfig) -> DriverConfig {
    DriverConfig {
        ffmpeg: FfmpegConfig {
            program: cfg.audio.ffmpeg.clone(),
            timeouts: Timeouts {
                first_byte: cfg.audio.start_timeout,
                stall: cfg.audio.stall_timeout,
                kill_grace: KILL_GRACE,
            },
            net: net_policy(cfg),
        },
        pause_keep: cfg.audio.pause_keep,
        prefetch_ttl: DEFAULT_PREFETCH_TTL,
    }
}

/// Lets the playback driver obtain streams from the provider registry.
#[derive(Debug, Clone)]
pub struct RegistrySource(pub Arc<Registry>);

#[async_trait]
impl StreamSource for RegistrySource {
    async fn stream(&self, track: &TrackRef) -> Result<StreamSpec, String> {
        // Provider errors display user-safe text without URLs or secrets.
        self.0.stream(track).await.map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use canens_api::{Health, router};
    use canens_core::Source;
    use tower::ServiceExt;
    use url::Url;

    use super::*;
    use crate::config::load_sources;

    fn sources(pairs: &[(&str, &str)]) -> SourcesConfig {
        let env = pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        load_sources(Some(std::path::Path::new("/nonexistent/canens.toml")), &env).unwrap()
    }

    #[test]
    fn registry_follows_enabled_flags() {
        let yt = Url::parse("https://www.youtube.com/watch?v=jNQXAC9IVRw").unwrap();
        let album = Url::parse("https://artist.bandcamp.com/album/first").unwrap();
        let radio = Url::parse("https://radio.example.org/stream").unwrap();

        let all = registry(&sources(&[]));
        assert_eq!(all.find(&yt).unwrap().id(), "youtube");
        assert_eq!(all.find(&album).unwrap().id(), "bandcamp");
        assert_eq!(all.find(&radio).unwrap().id(), "http");

        let no_yt = registry(&sources(&[("CANENS_YOUTUBE__ENABLED", "false")]));
        assert_eq!(no_yt.find(&yt).unwrap().id(), "http");

        let no_bandcamp = registry(&sources(&[("CANENS_BANDCAMP__ENABLED", "false")]));
        assert_eq!(no_bandcamp.find(&album).unwrap().id(), "http");

        let none = registry(&sources(&[
            ("CANENS_YOUTUBE__ENABLED", "false"),
            ("CANENS_HTTP_SOURCE__ENABLED", "false"),
        ]));
        assert!(none.find(&radio).is_none());
    }

    #[test]
    fn bandcamp_never_reaches_private_networks() {
        let cfg = sources(&[("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true")]);
        assert!(net_policy(&cfg).allow_private_networks);
        let provider = format!("{:?}", bandcamp(&cfg));
        assert!(
            provider.contains("allow_private_networks: false"),
            "{provider}"
        );
    }

    #[tokio::test]
    async fn counted_registry_raises_the_metric() {
        let cfg = sources(&[("CANENS_YOUTUBE__PROGRAM", "/nonexistent/yt-dlp")]);
        let metrics = Metrics::new("1.2.3");
        let yt = Url::parse("https://www.youtube.com/watch?v=jNQXAC9IVRw").unwrap();
        // The provider refuses this page without opening it.
        let bandcamp = Url::parse("https://artist.bandcamp.com/music").unwrap();
        let registry = counted_registry(&cfg, &metrics, SessionSignal::default());
        for link in [&yt, &bandcamp] {
            let err = registry
                .resolve(link, &resolve_limits(&cfg))
                .await
                .unwrap_err();
            assert!(matches!(err, ProviderError::Unavailable(_)), "{err}");
        }

        let request = Request::get("/metrics").body(Body::empty()).unwrap();
        let response = router(Health::default(), metrics)
            .oneshot(request)
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 65536)
            .await
            .unwrap();
        let body = std::str::from_utf8(&body).unwrap();
        for provider in ["youtube", "bandcamp"] {
            let series = format!(
                "canens_provider_errors_total{{provider=\"{provider}\",kind=\"unavailable\"}} 1"
            );
            assert!(body.contains(&series), "missing {series}: {body}");
        }
    }

    #[tokio::test]
    async fn stream_source_reports_user_safe_errors() {
        let cfg = sources(&[("CANENS_HTTP_SOURCE__ENABLED", "false")]);
        let source = RegistrySource(Arc::new(registry(&cfg)));
        let track = TrackRef {
            source: Source::Http,
            locator: "https://radio.example.org/secret-token".to_owned(),
            title: None,
            artist: None,
            duration: None,
            is_live: true,
            original_url: None,
        };
        let err = source.stream(&track).await.unwrap_err();
        assert_eq!(err, "this input is not supported");
    }

    #[test]
    fn driver_config_uses_audio_section() {
        let cfg = sources(&[
            ("CANENS_AUDIO__START_TIMEOUT", "5s"),
            ("CANENS_AUDIO__FFMPEG", "/opt/ffmpeg"),
            ("CANENS_HTTP_SOURCE__ALLOW_PRIVATE_NETWORKS", "true"),
        ]);
        let driver = driver_config(&cfg);
        assert_eq!(driver.ffmpeg.timeouts.first_byte, Duration::from_secs(5));
        assert_eq!(
            driver.ffmpeg.program,
            std::path::PathBuf::from("/opt/ffmpeg")
        );
        assert!(driver.ffmpeg.net.allow_private_networks);
        assert_eq!(driver.pause_keep, Duration::from_secs(60));
    }
}
