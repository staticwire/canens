// SPDX-License-Identifier: AGPL-3.0-or-later

//! The resolver of one room: turns links and saved playlists into tracks and
//! runs searches.
//!
//! One task per room takes requests in order and answers them in the same
//! order, so tracks land in the queue in the order of the commands, while
//! the actor keeps answering other commands.

use canens_core::{DropReason, TrackRef, UserId, sanitize_title};
use canens_providers::{Item, ProviderError, Registry, ResolveLimits};
use canens_store::Store;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use url::Url;

/// Shown when a link yields no playable track.
pub const NOTHING_PLAYABLE: &str = "nothing playable was found at this link";

/// Jobs waiting for the resolver of one room before new ones are refused.
pub(super) const JOB_QUEUE_CAPACITY: usize = 32;

/// Results that a list shows at most.
const RESULTS_SHOWN: usize = 5;

/// Results asked for, so that enough are left without those that are too long.
const RESULTS_ASKED: usize = 10;

/// Shown when the resolver has too many jobs waiting.
pub(super) const TOO_MANY_JOBS: &str = "too many links are waiting; try again shortly";

/// Reads user input as an http(s) link.
pub(super) fn parse_link(input: &str) -> Option<Url> {
    Url::parse(input.trim())
        .ok()
        .filter(|u| matches!(u.scheme(), "http" | "https"))
}

/// Where resolved tracks go in the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Placement {
    /// At the end.
    Back,
    /// At the front.
    Next,
    /// Right away.
    Now,
}

/// What to resolve.
#[derive(Debug, Clone)]
pub(crate) enum Request {
    /// A user-supplied link.
    Link(Url),
    /// The text of a search.
    Search(String),
    /// A result picked from the message `list`.
    Found { list: String, track: TrackRef },
    /// A saved playlist of `owner`.
    Playlist { owner: UserId, name: String },
}

/// One request, with what the actor needs to apply the answer.
#[derive(Debug)]
pub(crate) struct Job {
    /// The room's stop generation when the job was made.
    pub generation: u64,
    pub event_id: String,
    pub user: UserId,
    pub placement: Placement,
    pub request: Request,
    pub limits: ResolveLimits,
}

/// Tracks ready to be queued.
#[derive(Debug)]
pub(crate) struct Batch {
    /// Playlist or album name, if the input was a collection.
    pub playlist: Option<String>,
    pub tracks: Vec<TrackRef>,
    /// Entries left out while resolving.
    pub dropped: usize,
    /// Why the first of them was left out, if known.
    pub reason: Option<DropReason>,
}

/// What a [`Job`] gave, or a reason safe to show to users.
#[derive(Debug)]
pub(crate) enum Answer {
    /// Tracks to queue.
    Tracks(Result<Batch, String>),
    /// Search results to show.
    Results(Result<Vec<TrackRef>, String>),
}

/// The answer to a [`Job`].
#[derive(Debug)]
pub(crate) struct Done {
    /// The stop generation of the job.
    pub generation: u64,
    pub event_id: String,
    pub user: UserId,
    pub placement: Placement,
    /// The list that the answer replaces; `None` for a reply to the command.
    pub list: Option<String>,
    pub answer: Answer,
}

/// The resolver task; dropping this aborts it.
#[derive(Debug)]
pub(crate) struct Resolver {
    pub jobs: mpsc::Sender<Job>,
    pub done: mpsc::UnboundedReceiver<Done>,
    task: JoinHandle<()>,
}

impl Drop for Resolver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Resolver {
    /// Starts the resolver task of a room.
    pub fn spawn(registry: Arc<Registry>, store: Store) -> Self {
        let (jobs, mut job_rx) = mpsc::channel::<Job>(JOB_QUEUE_CAPACITY);
        let (done_tx, done) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(job) = job_rx.recv().await {
                let mut picked_from = None;
                let answer = match job.request {
                    Request::Link(url) => {
                        Answer::Tracks(resolve_link(&registry, &url, &job.limits).await)
                    }
                    Request::Search(text) => {
                        Answer::Results(search(&registry, &text, &job.limits).await)
                    }
                    Request::Found { list, track } => {
                        picked_from = Some(list);
                        Answer::Tracks(Ok(Batch {
                            playlist: None,
                            tracks: vec![track],
                            dropped: 0,
                            reason: None,
                        }))
                    }
                    Request::Playlist { owner, name } => {
                        Answer::Tracks(load_playlist(&store, &owner, &name).await)
                    }
                };
                let done = Done {
                    generation: job.generation,
                    event_id: job.event_id,
                    user: job.user,
                    placement: job.placement,
                    list: picked_from,
                    answer,
                };
                if done_tx.send(done).is_err() {
                    break;
                }
            }
        });
        Self { jobs, done, task }
    }
}

/// A provider failure as users see it; internal details go to the log.
fn provider_failure(e: &ProviderError) -> String {
    match e {
        ProviderError::Internal(_) => {
            tracing::warn!(error = %e, "resolving a link failed");
            "the link could not be resolved; try again later".to_owned()
        }
        _ => e.to_string(),
    }
}

async fn resolve_link(
    registry: &Registry,
    url: &Url,
    limits: &ResolveLimits,
) -> Result<Batch, String> {
    let resolved = registry
        .resolve(url, limits)
        .await
        .map_err(|e| provider_failure(&e))?;
    let mut tracks = Vec::with_capacity(resolved.items.len());
    let mut unresolved = 0;
    for item in resolved.items {
        match item {
            Item::Ready(track) => tracks.push(track),
            Item::Unresolved { .. } => unresolved += 1,
        }
    }
    if tracks.is_empty() {
        return Err(NOTHING_PLAYABLE.to_owned());
    }
    let reason = if resolved.skipped_too_long > 0 {
        Some(DropReason::TooLong)
    } else if resolved.truncated > 0 {
        Some(DropReason::PlaylistLimit)
    } else {
        None
    };
    Ok(Batch {
        playlist: resolved.title.as_deref().map(sanitize_title),
        tracks,
        dropped: unresolved + resolved.skipped_too_long + resolved.truncated,
        reason,
    })
}

/// Finds the first tracks for `text` that are not too long.
async fn search(
    registry: &Registry,
    text: &str,
    limits: &ResolveLimits,
) -> Result<Vec<TrackRef>, String> {
    let mut tracks = registry
        .search(text, RESULTS_ASKED)
        .await
        .or_else(|e| match e {
            ProviderError::NotFound => Ok(Vec::new()),
            ProviderError::Unsupported => {
                Err("search is not available here; send a link".to_owned())
            }
            ProviderError::Internal(_) => {
                tracing::warn!(error = %e, "a search failed");
                Err("the search failed; try again later".to_owned())
            }
            _ => Err(e.to_string()),
        })?;
    if tracks.is_empty() {
        return Err("nothing was found".to_owned());
    }
    if let Some(max) = limits.max_track_duration {
        tracks.retain(|t| t.duration.is_none_or(|d| d <= max));
    }
    if tracks.is_empty() {
        return Err("every result is longer than this room allows".to_owned());
    }
    tracks.truncate(RESULTS_SHOWN);
    Ok(tracks)
}

async fn load_playlist(store: &Store, owner: &UserId, name: &str) -> Result<Batch, String> {
    match store.load_playlist(owner, name).await {
        Ok(Some(tracks)) if !tracks.is_empty() => Ok(Batch {
            playlist: Some(sanitize_title(name.trim())),
            tracks,
            dropped: 0,
            reason: None,
        }),
        Ok(Some(_)) => Err("this playlist is empty".to_owned()),
        Ok(None) => Err(format!(
            "you have no playlist named \"{}\"",
            sanitize_title(name)
        )),
        Err(e) => {
            tracing::warn!(error = %e, "could not read a playlist");
            Err("could not read the playlist".to_owned())
        }
    }
}
