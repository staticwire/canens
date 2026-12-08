// SPDX-License-Identifier: AGPL-3.0-or-later

//! Property tests for the room queue.

#![allow(clippy::unwrap_used)]

use std::collections::HashSet;
use std::time::Duration;

use canens_core::queue::Queue;
use canens_core::{EntryId, Limits, Source, TrackRef, UserId};
use proptest::prelude::*;
use rand::SeedableRng as _;
use rand_chacha::ChaCha8Rng;
use time::OffsetDateTime;

const MAX_QUEUE: usize = 20;
const HISTORY_CAP: usize = 5;

#[derive(Debug, Clone)]
enum Op {
    PushBack(u8, usize),
    PushNext(u8, usize),
    PlayNow(u8, usize),
    Advance,
    SkipTo(usize),
    Previous,
    Remove(usize, usize),
    RemoveByUser(u8),
    RemoveDupes,
    Move(usize, usize),
    Swap(usize, usize),
    Shuffle(u64),
    Reverse,
    Clear,
    Stop,
    RepeatTrack,
    RepeatQueue,
    RepeatOff,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..3, 0usize..30).prop_map(|(u, n)| Op::PushBack(u, n)),
        (0u8..3, 0usize..30).prop_map(|(u, n)| Op::PushNext(u, n)),
        (0u8..3, 0usize..30).prop_map(|(u, n)| Op::PlayNow(u, n)),
        Just(Op::Advance),
        (0usize..25).prop_map(Op::SkipTo),
        Just(Op::Previous),
        (0usize..25, 0usize..25).prop_map(|(a, b)| Op::Remove(a, b)),
        (0u8..3).prop_map(Op::RemoveByUser),
        Just(Op::RemoveDupes),
        (0usize..25, 0usize..25).prop_map(|(a, b)| Op::Move(a, b)),
        (0usize..25, 0usize..25).prop_map(|(a, b)| Op::Swap(a, b)),
        any::<u64>().prop_map(Op::Shuffle),
        Just(Op::Reverse),
        Just(Op::Clear),
        Just(Op::Stop),
        Just(Op::RepeatTrack),
        Just(Op::RepeatQueue),
        Just(Op::RepeatOff),
    ]
}

fn user(n: u8) -> UserId {
    UserId::parse(&format!("@u{n}:example.org")).unwrap()
}

fn tracks(n: usize) -> Vec<TrackRef> {
    (0..n)
        .map(|i| TrackRef {
            source: Source::Youtube,
            // Few distinct locators so that duplicates occur.
            locator: format!("t{}", i % 7),
            title: None,
            artist: None,
            duration: Some(Duration::from_secs(60)),
            is_live: false,
            original_url: None,
        })
        .collect()
}

fn ids(q: &Queue) -> Vec<EntryId> {
    q.upcoming().map(|e| e.id).collect()
}

fn all_ids(q: &Queue) -> Vec<EntryId> {
    q.current()
        .iter()
        .copied()
        .chain(q.upcoming())
        .chain(q.history())
        .map(|e| e.id)
        .collect()
}

fn apply(q: &mut Queue, op: &Op, limits: &Limits) {
    let now = OffsetDateTime::UNIX_EPOCH;
    match *op {
        Op::PushBack(u, n) => drop(q.push_back(tracks(n), &user(u), now, limits)),
        Op::PushNext(u, n) => drop(q.push_next(tracks(n), &user(u), now, limits)),
        Op::PlayNow(u, n) => drop(q.play_now(tracks(n), &user(u), now, limits)),
        Op::Advance => drop(q.advance()),
        Op::SkipTo(p) => drop(q.skip_to(p)),
        // `previous` re-queues the current entry without consulting limits, so
        // it is only exercised while there is room, like the player would.
        Op::Previous => {
            if q.len_upcoming() < limits.max_queue {
                drop(q.previous());
            }
        }
        Op::Remove(a, b) => drop(q.remove_positions(a, b)),
        Op::RemoveByUser(u) => drop(q.remove_by_user(&user(u))),
        Op::RemoveDupes => drop(q.remove_dupes()),
        Op::Move(a, b) => drop(q.move_entry(a, b)),
        Op::Swap(a, b) => drop(q.swap(a, b)),
        Op::Shuffle(seed) => q.shuffle(&mut ChaCha8Rng::seed_from_u64(seed)),
        Op::Reverse => q.reverse(),
        Op::Clear => q.clear(),
        Op::Stop => q.stop(),
        Op::RepeatTrack => q.set_repeat(canens_core::queue::Repeat::Track),
        Op::RepeatQueue => q.set_repeat(canens_core::queue::Repeat::Queue),
        Op::RepeatOff => q.set_repeat(canens_core::queue::Repeat::Off),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn invariants_hold_after_any_operations(ops in prop::collection::vec(op(), 0..60)) {
        let limits = Limits { max_queue: MAX_QUEUE, ..Limits::default() };
        let mut q = Queue::with_history_cap(HISTORY_CAP);
        for o in &ops {
            let before = ids(&q);
            apply(&mut q, o, &limits);
            prop_assert!(q.len_upcoming() <= MAX_QUEUE);
            prop_assert!(q.history().count() <= HISTORY_CAP);
            match o {
                Op::Shuffle(_) | Op::Reverse => {
                    let mut a = before.clone();
                    let mut b = ids(&q);
                    a.sort();
                    b.sort();
                    prop_assert_eq!(a, b);
                }
                Op::Move(..) | Op::Swap(..) => prop_assert_eq!(before.len(), q.len_upcoming()),
                _ => {}
            }
            // Entries evicted from history are gone, so uniqueness is checked
            // over what is still held.
            let held = all_ids(&q);
            let unique: HashSet<_> = held.iter().collect();
            prop_assert_eq!(unique.len(), held.len());
        }
    }
}
