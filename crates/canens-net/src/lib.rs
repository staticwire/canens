// SPDX-License-Identifier: AGPL-3.0-or-later

//! Network helpers for Canens: guarded HTTP client, ICY metadata demuxing and playlist parsing.

mod guard;
mod icy;
mod playlist;

pub use guard::{
    GuardedClient, NetError, NetPolicy, check_url, classify, client, is_forbidden, redirect_allowed,
};
pub use icy::{IcyDemux, IcyMeta, parse_icy_meta};
pub use playlist::{parse_m3u, parse_pls};
