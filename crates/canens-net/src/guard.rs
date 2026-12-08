// SPDX-License-Identifier: AGPL-3.0-or-later

//! Guarded HTTP client: SSRF protection for user-supplied URLs.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect;
use url::{Host, Url};

/// Network policy for user-supplied URLs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPolicy {
    pub allow_private_networks: bool,
    pub max_redirects: usize,
    pub connect_timeout: Duration,
}

impl Default for NetPolicy {
    fn default() -> Self {
        Self {
            allow_private_networks: false,
            max_redirects: 5,
            connect_timeout: Duration::from_secs(10),
        }
    }
}

/// Errors of the guarded client. Display never includes a URL.
#[derive(Debug, thiserror::Error)]
pub enum NetError {
    #[error("only http and https urls are allowed")]
    Scheme,
    #[error("destination is in a forbidden network")]
    Forbidden,
    #[error("too many redirects")]
    TooManyRedirects,
    #[error("http request failed")]
    Http(#[source] reqwest::Error),
}

/// Returns true for addresses a user-supplied URL must not reach by default:
/// loopback, private, link-local, CGNAT, ULA, unspecified, multicast,
/// broadcast, and IPv4-mapped or IPv4-compatible forms of those.
#[must_use]
pub fn is_forbidden(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => is_forbidden_v6(v6),
    }
}

fn is_forbidden_v4(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        // 0.0.0.0/8 ("this network").
        || a == 0
        // 100.64.0.0/10 (carrier-grade NAT).
        || (a == 100 && (b & 0xc0) == 0x40)
}

fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return true;
    }
    let seg = ip.segments();
    // fc00::/7 (unique local) and fe80::/10 (link-local).
    if (seg[0] & 0xfe00) == 0xfc00 || (seg[0] & 0xffc0) == 0xfe80 {
        return true;
    }
    // ::ffff:a.b.c.d (mapped) and ::a.b.c.d (compatible) embed an IPv4 address.
    let embedded = if let Some(v4) = ip.to_ipv4_mapped() {
        Some(v4)
    } else if seg[..6].iter().all(|s| *s == 0) {
        let [c, d] = [seg[6].to_be_bytes(), seg[7].to_be_bytes()];
        Some(Ipv4Addr::new(c[0], c[1], d[0], d[1]))
    } else {
        None
    };
    embedded.is_some_and(is_forbidden_v4)
}

/// Checks the scheme and, for IP literals, the address. Hostnames are
/// checked by the resolver at connection time.
pub fn check_url(url: &Url, policy: &NetPolicy) -> Result<(), NetError> {
    if !matches!(url.scheme(), "http" | "https") {
        return Err(NetError::Scheme);
    }
    if policy.allow_private_networks {
        return Ok(());
    }
    let ip = match url.host() {
        Some(Host::Ipv4(v4)) => IpAddr::V4(v4),
        Some(Host::Ipv6(v6)) => IpAddr::V6(v6),
        Some(Host::Domain(_)) => return Ok(()),
        None => return Err(NetError::Scheme),
    };
    if is_forbidden(ip) {
        Err(NetError::Forbidden)
    } else {
        Ok(())
    }
}

/// Decides whether a redirect to `next` may be followed. `hops` is the number
/// of redirects already followed plus this one (reqwest's `previous().len()`).
pub fn redirect_allowed(next: &Url, hops: usize, policy: &NetPolicy) -> Result<(), NetError> {
    if hops > policy.max_redirects {
        return Err(NetError::TooManyRedirects);
    }
    check_url(next, policy)
}

/// DNS resolver that drops forbidden addresses before reqwest can connect.
#[derive(Debug)]
struct GuardedResolver {
    allow_private_networks: bool,
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let allow = self.allow_private_networks;
        Box::pin(async move {
            let found: Vec<SocketAddr> =
                tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            let total = found.len();
            let kept: Vec<SocketAddr> = if allow {
                found
            } else {
                found
                    .into_iter()
                    .filter(|a| !is_forbidden(a.ip()))
                    .collect()
            };
            if kept.is_empty() && total > 0 {
                return Err(
                    Box::new(NetError::Forbidden) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            Ok(Box::new(kept.into_iter()) as Addrs)
        })
    }
}

/// Builds the guarded client: custom resolver, per-hop redirect checks,
/// rustls, no environment proxies.
pub fn client(policy: &NetPolicy) -> Result<reqwest::Client, NetError> {
    let policy = *policy;
    let redirects = redirect::Policy::custom(move |attempt| {
        match redirect_allowed(attempt.url(), attempt.previous().len(), &policy) {
            Ok(()) => attempt.follow(),
            Err(e) => attempt.error(e),
        }
    });
    reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(Arc::new(GuardedResolver {
            allow_private_networks: policy.allow_private_networks,
        }))
        .redirect(redirects)
        .connect_timeout(policy.connect_timeout)
        .user_agent(concat!("Canens/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| NetError::Http(e.without_url()))
}

/// Issues a GET after `check_url`. reqwest never consults the resolver for IP
/// literals, so the first hop must be checked here; later hops are checked by
/// the redirect policy.
pub async fn get(
    client: &reqwest::Client,
    url: &Url,
    policy: &NetPolicy,
) -> Result<reqwest::Response, NetError> {
    check_url(url, policy)?;
    client.get(url.clone()).send().await.map_err(classify)
}

/// Maps a request error to a `NetError`, recovering guard rejections that
/// reqwest wrapped (resolver and redirect errors). The URL is stripped from
/// anything left as `Http`.
#[must_use]
pub fn classify(err: reqwest::Error) -> NetError {
    let mut src: Option<&(dyn std::error::Error + 'static)> = Some(&err);
    while let Some(e) = src {
        match e.downcast_ref::<NetError>() {
            Some(NetError::Scheme) => return NetError::Scheme,
            Some(NetError::Forbidden) => return NetError::Forbidden,
            Some(NetError::TooManyRedirects) => return NetError::TooManyRedirects,
            _ => {}
        }
        src = e.source();
    }
    NetError::Http(err.without_url())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn forbidden_addresses() {
        for s in [
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "169.254.0.1",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "0.1.2.3",
            "224.0.0.1",
            "239.255.255.255",
            "255.255.255.255",
            "::1",
            "::",
            "fe80::1",
            "fc00::1",
            "fd12:3456::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:100.64.0.1",
            "::ffff:192.168.0.1",
            "::ffff:255.255.255.255",
            "::ffff:0.0.0.0",
            "::127.0.0.1",
            "::10.0.0.1",
            "::169.254.169.254",
        ] {
            assert!(is_forbidden(ip(s)), "{s} must be forbidden");
        }
    }

    #[test]
    fn public_addresses_allowed() {
        for s in [
            "1.1.1.1",
            "8.8.8.8",
            "172.15.255.255",
            "172.32.0.1",
            "100.63.255.255",
            "100.128.0.1",
            "169.253.0.1",
            "2606:4700::1111",
            "::ffff:8.8.8.8",
            "2001:db8::1",
        ] {
            assert!(!is_forbidden(ip(s)), "{s} must be allowed");
        }
    }

    #[test]
    fn check_url_rejects_other_schemes() {
        let p = NetPolicy::default();
        for s in [
            "ftp://example.org/a",
            "file:///etc/passwd",
            "gopher://example.org/",
        ] {
            assert!(
                matches!(check_url(&url(s), &p), Err(NetError::Scheme)),
                "{s}"
            );
        }
        assert!(check_url(&url("https://example.org/a"), &p).is_ok());
        assert!(check_url(&url("http://1.1.1.1/a"), &p).is_ok());
    }

    #[test]
    fn check_url_blocks_obfuscated_ip_literals() {
        let p = NetPolicy::default();
        for s in [
            "http://2130706433/",
            "http://0x7f.1/",
            "http://0177.0.0.1/",
            "http://127.1/",
            "http://[::ffff:127.0.0.1]/",
            "http://[::1]:8080/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[fe80::1]/",
        ] {
            assert!(
                matches!(check_url(&url(s), &p), Err(NetError::Forbidden)),
                "{s}"
            );
        }
    }

    #[test]
    fn check_url_allows_private_when_configured() {
        let p = NetPolicy {
            allow_private_networks: true,
            ..NetPolicy::default()
        };
        assert!(check_url(&url("http://127.0.0.1:8000/"), &p).is_ok());
        assert!(check_url(&url("http://[::1]/"), &p).is_ok());
        assert!(matches!(
            check_url(&url("ftp://127.0.0.1/"), &p),
            Err(NetError::Scheme)
        ));
    }

    #[test]
    fn redirect_allowed_checks_hops_and_target() {
        let p = NetPolicy::default();
        let public = url("https://example.org/next");
        assert!(redirect_allowed(&public, 1, &p).is_ok());
        assert!(redirect_allowed(&public, 5, &p).is_ok());
        assert!(matches!(
            redirect_allowed(&public, 6, &p),
            Err(NetError::TooManyRedirects)
        ));
        assert!(matches!(
            redirect_allowed(&url("http://169.254.169.254/"), 1, &p),
            Err(NetError::Forbidden)
        ));
        assert!(matches!(
            redirect_allowed(&url("http://10.0.0.1/"), 1, &p),
            Err(NetError::Forbidden)
        ));
        assert!(matches!(
            redirect_allowed(&url("ftp://example.org/"), 1, &p),
            Err(NetError::Scheme)
        ));
        let lax = NetPolicy {
            allow_private_networks: true,
            ..p
        };
        assert!(redirect_allowed(&url("http://10.0.0.1/"), 1, &lax).is_ok());
    }

    #[test]
    fn display_has_no_url() {
        for e in [
            NetError::Scheme,
            NetError::Forbidden,
            NetError::TooManyRedirects,
        ] {
            assert!(!e.to_string().contains("://"), "{e}");
        }
    }
}
