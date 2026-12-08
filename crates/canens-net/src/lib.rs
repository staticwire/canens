// SPDX-License-Identifier: AGPL-3.0-or-later

//! Network helpers for Canens: ICY metadata demuxing and playlist parsing.

mod icy;
mod playlist;

pub use icy::{IcyDemux, IcyMeta, parse_icy_meta};
pub use playlist::{parse_m3u, parse_pls};
