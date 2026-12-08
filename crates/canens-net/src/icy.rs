// SPDX-License-Identifier: AGPL-3.0-or-later

//! ICY (SHOUTcast/Icecast) in-band metadata demuxer.

/// Parsed ICY metadata block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IcyMeta {
    pub stream_title: Option<String>,
}

#[derive(Debug)]
enum State {
    /// Audio bytes left before the next length byte.
    Audio(usize),
    /// Next byte is the metadata length (in 16-byte units).
    Len,
    /// Collecting a metadata block of `need` bytes.
    Meta { need: usize, buf: Vec<u8> },
}

/// Incremental demuxer separating audio bytes from metadata blocks.
#[derive(Debug)]
pub struct IcyDemux {
    metaint: usize,
    state: State,
}

impl IcyDemux {
    /// Creates a demuxer for a stream with the given `icy-metaint`.
    /// A `metaint` of 0 means the stream carries no metadata.
    #[must_use]
    pub fn new(metaint: usize) -> Self {
        Self {
            metaint,
            state: State::Audio(metaint),
        }
    }

    /// Splits raw bytes into audio (appended to `audio`) and completed metadata blocks.
    pub fn push(&mut self, input: &[u8], audio: &mut Vec<u8>) -> Vec<IcyMeta> {
        let mut metas = Vec::new();
        if self.metaint == 0 {
            audio.extend_from_slice(input);
            return metas;
        }
        let mut rest = input;
        while let Some((&first, tail)) = rest.split_first() {
            match &mut self.state {
                State::Audio(left) => {
                    let n = (*left).min(rest.len());
                    audio.extend_from_slice(&rest[..n]);
                    rest = &rest[n..];
                    *left -= n;
                    if *left == 0 {
                        self.state = State::Len;
                    }
                }
                State::Len => {
                    rest = tail;
                    let need = usize::from(first) * 16;
                    self.state = if need == 0 {
                        State::Audio(self.metaint)
                    } else {
                        State::Meta {
                            need,
                            buf: Vec::with_capacity(need),
                        }
                    };
                }
                State::Meta { need, buf } => {
                    let n = (*need - buf.len()).min(rest.len());
                    buf.extend_from_slice(&rest[..n]);
                    rest = &rest[n..];
                    if buf.len() == *need {
                        metas.push(parse_icy_meta(buf));
                        self.state = State::Audio(self.metaint);
                    }
                }
            }
        }
        metas
    }
}

const KEY: &str = "StreamTitle='";

/// Parses a raw metadata block such as `StreamTitle='Artist - Title';`.
///
/// The title ends at the last `';` before an optional `StreamUrl=` field, so
/// quotes inside the title are kept verbatim. Invalid UTF-8 is replaced
/// lossily and trailing NUL padding is stripped. An empty title yields `None`.
#[must_use]
pub fn parse_icy_meta(block: &[u8]) -> IcyMeta {
    let end = block.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    let text = String::from_utf8_lossy(&block[..end]);
    let stream_title = text.find(KEY).and_then(|i| {
        let rest = &text[i + KEY.len()..];
        let value = match rest.find("';StreamUrl=") {
            Some(j) => &rest[..j],
            None => match rest.rfind("';") {
                Some(j) => &rest[..j],
                None => rest.strip_suffix('\'').unwrap_or(rest),
            },
        };
        let value = value.trim();
        (!value.is_empty()).then(|| value.to_owned())
    });
    IcyMeta { stream_title }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn meta_block(text: &[u8]) -> Vec<u8> {
        let units = text.len().div_ceil(16);
        let mut out = vec![u8::try_from(units).unwrap()];
        out.extend_from_slice(text);
        out.resize(1 + units * 16, 0);
        out
    }

    fn run(metaint: usize, chunks: &[&[u8]]) -> (Vec<u8>, Vec<IcyMeta>) {
        let mut d = IcyDemux::new(metaint);
        let mut audio = Vec::new();
        let mut metas = Vec::new();
        for c in chunks {
            metas.extend(d.push(c, &mut audio));
        }
        (audio, metas)
    }

    fn title(s: &str) -> IcyMeta {
        IcyMeta {
            stream_title: Some(s.to_owned()),
        }
    }

    #[test]
    fn zero_length_block_means_no_metadata() {
        let mut s = vec![1u8, 2, 3, 4];
        s.push(0);
        s.extend([5, 6, 7, 8]);
        s.push(0);
        let (audio, metas) = run(4, &[&s]);
        assert_eq!(audio, vec![1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(metas.len(), 0);
    }

    #[test]
    fn extracts_title_between_audio() {
        let mut s = vec![9u8; 4];
        s.extend(meta_block(b"StreamTitle='A - B';"));
        s.extend([8u8; 4]);
        let (audio, metas) = run(4, &[&s]);
        assert_eq!(audio, [9, 9, 9, 9, 8, 8, 8, 8]);
        assert_eq!(metas, vec![title("A - B")]);
    }

    #[test]
    fn metaint_one() {
        let mut s = vec![1u8];
        s.extend(meta_block(b"StreamTitle='X';"));
        s.push(2);
        s.push(0);
        s.push(3);
        let (audio, metas) = run(1, &[&s]);
        assert_eq!(audio, vec![1, 2, 3]);
        assert_eq!(metas, vec![title("X")]);
    }

    #[test]
    fn block_split_across_pushes() {
        let mut s = vec![7u8; 3];
        s.extend(meta_block(b"StreamTitle='Split Title';"));
        s.extend([6u8; 3]);
        for cut in 0..=s.len() {
            let (audio, metas) = run(3, &[&s[..cut], &s[cut..]]);
            assert_eq!(audio, [7, 7, 7, 6, 6, 6], "cut {cut}");
            assert_eq!(metas, vec![title("Split Title")], "cut {cut}");
        }
    }

    #[test]
    fn byte_by_byte() {
        let mut s = vec![7u8; 3];
        s.extend(meta_block(b"StreamTitle='T';"));
        s.extend([6u8; 3]);
        let chunks: Vec<&[u8]> = s.chunks(1).collect();
        let (audio, metas) = run(3, &chunks);
        assert_eq!(audio, [7, 7, 7, 6, 6, 6]);
        assert_eq!(metas, vec![title("T")]);
    }

    #[test]
    fn parse_basic() {
        assert_eq!(
            parse_icy_meta(b"StreamTitle='Artist - Song';"),
            title("Artist - Song")
        );
    }

    #[test]
    fn parse_strips_nul_padding_and_trims() {
        assert_eq!(
            parse_icy_meta(b"StreamTitle='  Song  ';\0\0\0\0"),
            title("Song")
        );
    }

    #[test]
    fn parse_empty_title_is_none() {
        assert_eq!(parse_icy_meta(b"StreamTitle='';").stream_title, None);
        assert_eq!(parse_icy_meta(b"").stream_title, None);
        assert_eq!(
            parse_icy_meta(b"StreamUrl='http://example.org';").stream_title,
            None
        );
    }

    #[test]
    fn parse_quotes_inside_title() {
        assert_eq!(
            parse_icy_meta(b"StreamTitle='Artist - It''s';"),
            title("Artist - It''s")
        );
        assert_eq!(
            parse_icy_meta(b"StreamTitle='Don't Stop';"),
            title("Don't Stop")
        );
    }

    #[test]
    fn parse_ignores_following_fields() {
        assert_eq!(
            parse_icy_meta(b"StreamTitle='A; B';StreamUrl='http://example.org/';"),
            title("A; B")
        );
    }

    #[test]
    fn parse_invalid_utf8_is_lossy() {
        let t = parse_icy_meta(b"StreamTitle='Caf\xe9';")
            .stream_title
            .unwrap();
        assert_eq!(t, "Caf\u{fffd}");
    }

    proptest! {
        #[test]
        fn any_split_points_give_same_result(
            metaint in 1usize..40,
            segments in proptest::collection::vec(
                (proptest::collection::vec(any::<u8>(), 0..60),
                 proptest::option::of("[a-zA-Z0-9 ]{1,40}")),
                1..6),
            cuts in proptest::collection::vec(any::<prop::sample::Index>(), 0..8),
        ) {
            // Build a valid stream: exactly `metaint` audio bytes, then a block.
            let mut stream = Vec::new();
            let mut expected_audio = Vec::<u8>::new();
            let mut expected_metas = Vec::new();
            for (raw, t) in &segments {
                let mut a = raw.clone();
                a.resize(metaint, 0xAB);
                expected_audio.extend(&a);
                stream.extend(&a);
                match t {
                    Some(t) => {
                        stream.extend(meta_block(format!("StreamTitle='{t}';").as_bytes()));
                        expected_metas.push(parse_icy_meta(format!("StreamTitle='{t}';").as_bytes()));
                    }
                    None => stream.push(0),
                }
            }
            let mut points: Vec<usize> = cuts.iter().map(|i| i.index(stream.len() + 1)).collect();
            points.sort_unstable();
            let mut chunks: Vec<&[u8]> = Vec::new();
            let mut prev = 0;
            for p in points {
                chunks.push(&stream[prev..p]);
                prev = p;
            }
            chunks.push(&stream[prev..]);
            let (audio, metas) = run(metaint, &chunks);
            prop_assert_eq!(audio, expected_audio);
            prop_assert_eq!(metas, expected_metas);
        }
    }
}
