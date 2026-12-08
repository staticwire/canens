// SPDX-License-Identifier: AGPL-3.0-or-later

//! Parsers for m3u and pls playlists.

use url::Url;

fn http_url(s: &str) -> Option<Url> {
    let url = Url::parse(s.trim()).ok()?;
    matches!(url.scheme(), "http" | "https").then_some(url)
}

fn strip_bom(body: &str) -> &str {
    body.strip_prefix('\u{feff}').unwrap_or(body)
}

/// Parses an m3u/m3u8 body, returning absolute http(s) URLs in order.
/// Comments, `#EXT` directives, relative URLs and other schemes are ignored.
#[must_use]
pub fn parse_m3u(body: &str) -> Vec<Url> {
    strip_bom(body)
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .filter_map(http_url)
        .collect()
}

/// Parses a pls body, returning absolute http(s) `FileN=` URLs in `N` order.
#[must_use]
pub fn parse_pls(body: &str) -> Vec<Url> {
    let mut entries: Vec<(u32, Url)> = strip_bom(body)
        .lines()
        .filter_map(|line| {
            let (key, value) = line.split_once('=')?;
            let key = key.trim();
            let prefix = key.get(..4)?;
            if !prefix.eq_ignore_ascii_case("file") {
                return None;
            }
            let n: u32 = key[4..].parse().ok()?;
            Some((n, http_url(value)?))
        })
        .collect();
    entries.sort_by_key(|(n, _)| *n);
    entries.into_iter().map(|(_, u)| u).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[Url]) -> Vec<&str> {
        v.iter().map(Url::as_str).collect()
    }

    #[test]
    fn m3u_crlf_bom_comments() {
        let body = "\u{feff}#EXTM3U\r\n#EXTINF:-1,Name\r\nhttp://example.org/a.mp3\r\n\r\n# note\r\n  https://example.org/b  \r\n";
        assert_eq!(
            s(&parse_m3u(body)),
            ["http://example.org/a.mp3", "https://example.org/b"]
        );
    }

    #[test]
    fn m3u_ignores_relative_and_other_schemes() {
        let body = "rel/a.mp3\n/abs.mp3\nfile:///etc/passwd\nftp://example.org/x\nhttp://example.org/ok\nnot a url\n";
        assert_eq!(s(&parse_m3u(body)), ["http://example.org/ok"]);
    }

    #[test]
    fn m3u_empty() {
        assert_eq!(parse_m3u("").len(), 0);
    }

    #[test]
    fn pls_orders_by_number() {
        let body = "[playlist]\r\nNumberOfEntries=2\r\nFile2=http://example.org/two\r\nTitle2=Two\r\nFile1=http://example.org/one\r\nLength1=-1\r\nVersion=2\r\n";
        assert_eq!(
            s(&parse_pls(body)),
            ["http://example.org/one", "http://example.org/two"]
        );
    }

    #[test]
    fn pls_numeric_not_lexical_and_case_insensitive() {
        let body =
            "\u{feff}[playlist]\nfile10=http://example.org/10\nFILE2 = http://example.org/2\n";
        assert_eq!(
            s(&parse_pls(body)),
            ["http://example.org/2", "http://example.org/10"]
        );
    }

    #[test]
    fn pls_ignores_non_http_and_relative() {
        let body = "File1=rel.mp3\nFile2=file:///x\nFile3=https://example.org/ok\nFileX=http://example.org/bad\nFile4=\n";
        assert_eq!(s(&parse_pls(body)), ["https://example.org/ok"]);
    }
}
