//! How far the clock of this machine is from the clock of the bucket.
//!
//! Clean-up deletes what a query no longer protects, and the end of that protection is a time. It is
//! right only while the clocks of two machines differ by less than its margin. Every answer of the
//! bucket says when it was given, so each request also compares the clocks, at no cost.
use super::{ObjectStore, Storage, StorageError};
use nabedra_rt::time;
use std::{
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::time::Instant;

/// How far a clock may be from the bucket's.
pub(crate) const CLOCK_LIMIT_MS: i64 = 2_000;
/// Two clocks, one too early and one too late by the limit. Clean-up waits for this long.
pub(crate) const CLOCK_MARGIN_MS: u64 = 2 * CLOCK_LIMIT_MS as u64;
/// The date of an answer has no fraction of a second.
const DATE_MS: i64 = 1_000;

/// This clock minus the clock of the bucket, in milliseconds. It lies between the two.
#[derive(Clone, Copy)]
struct Ahead {
    least: i64,
    most: i64,
    at: Instant,
}

/// What the answers of one bucket say about the clock of this machine.
#[derive(Default)]
pub struct Clock {
    known: Mutex<Option<Ahead>>,
    /// Whether to tell when the clock becomes wrong or right.
    quiet: bool,
}

/// When a request was sent.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Sent(i64);

fn wall() -> i64 {
    unix_ms(time::wall_now())
}
fn unix_ms(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

impl Clock {
    /// Every client of this process talks to the same store.
    pub(super) fn of_process() -> &'static Self {
        static CLOCK: Clock = Clock {
            known: Mutex::new(None),
            quiet: false,
        };
        &CLOCK
    }
    #[cfg(all(test, feature = "sim"))]
    pub(crate) fn quiet() -> Self {
        Self {
            quiet: true,
            ..Self::default()
        }
    }

    pub(crate) fn sent() -> Sent {
        Sent(wall())
    }
    /// The answer to a request arrived now, with the `Date` that it has.
    pub(crate) fn answered(&self, sent: Sent, date: Option<&str>) {
        let date = date.and_then(|date| httpdate::parse_http_date(date).ok());
        if let Some(date) = date {
            self.compare(sent, date);
        }
    }
    pub(crate) fn compare(&self, Sent(sent): Sent, date: SystemTime) {
        let (date, now) = (unix_ms(date), wall());
        // Set back in the middle of the request.
        if now < sent {
            return;
        }
        let new = Ahead {
            least: sent - date - DATE_MS,
            most: now - date,
            at: time::now(),
        };
        let (before, after) = {
            let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
            let old = known.map(Ahead::now);
            let both = old.map(|old| Ahead {
                least: old.least.max(new.least),
                most: old.most.min(new.most),
                at: new.at,
            });
            // When they contradict each other, somebody has set the clock.
            let after = both.filter(|both| both.least <= both.most).unwrap_or(new);
            *known = Some(after);
            (old.and_then(Ahead::wrong), after.wrong())
        };
        if self.quiet || before.is_some() == after.is_some() {
            return;
        }
        match after {
            Some(ms) => eprintln!(
                "nabedra: the clock of this machine is {} the bucket's. Until it is right, this \
                 machine deletes no old files and starts no queries, because files that a query \
                 still reads could be lost. Set the clock and keep it right, for example with: \
                 timedatectl set-ntp true",
                apart(ms)
            ),
            None => eprintln!(
                "nabedra: the clock of this machine is right again. It deletes old files and \
                 starts queries."
            ),
        }
    }

    fn known(&self) -> Option<Ahead> {
        let known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        known.map(Ahead::now)
    }
    /// How far this clock is ahead of the bucket's, if that is certainly too much.
    pub(crate) fn wrong_by_ms(&self) -> Option<i64> {
        self.known().and_then(Ahead::wrong)
    }
}

/// The time that machines compare with each other. With a wrong clock it is the bucket's, so that the
/// others still understand this machine and it holds copies of what they accept.
pub(crate) fn common_now_ms() -> u64 {
    let ahead = Clock::of_process().wrong_by_ms().unwrap_or(0);
    crate::node::queue_runtime::now_ms().saturating_add_signed(-ahead)
}

/// `4.9 s ahead of`, for a sentence.
pub(crate) fn apart(ahead_ms: i64) -> String {
    let side = if ahead_ms < 0 { "behind" } else { "ahead of" };
    format!("{:.1} s {side}", ahead_ms.unsigned_abs() as f64 / 1_000.0)
}

impl Ahead {
    /// What is known grows old: a clock that somebody corrects slowly moves by 1 ms in 2 s.
    fn now(self) -> Self {
        let at = time::now();
        let moved = (at.saturating_duration_since(self.at) / 2_000).as_millis() as i64;
        if moved == 0 {
            return self;
        }
        Self {
            least: self.least - moved,
            most: self.most + moved,
            at,
        }
    }
    fn wrong(self) -> Option<i64> {
        (self.least > CLOCK_LIMIT_MS || self.most < -CLOCK_LIMIT_MS)
            .then_some(self.least.midpoint(self.most))
    }
}

impl<B: ObjectStore> Storage<B> {
    /// Before anything that is right only with a right clock.
    pub(crate) fn check_clock(&self) -> Result<(), StorageError> {
        match self.backend.clock().and_then(Clock::wrong_by_ms) {
            Some(_) => Err(StorageError::ClockWrong),
            None => Ok(()),
        }
    }
    /// How far this clock is ahead of the bucket's, if that is certainly too much.
    #[cfg(feature = "olap")]
    pub(crate) fn clock_wrong_by_ms(&self) -> Option<i64> {
        self.backend.clock().and_then(Clock::wrong_by_ms)
    }
    /// The time for clean-up. While the answers don't show yet that the clock is not ahead by more
    /// than the limit, it is earlier by what is possible.
    pub(crate) fn clean_up_now_ms(&self) -> u64 {
        let known = self.backend.clock().and_then(Clock::known);
        let late = known.map_or(0, |ahead| ahead.most - CLOCK_LIMIT_MS);
        crate::node::queue_runtime::now_ms().saturating_sub(late.max(0) as u64)
    }
    /// How much sooner than at the end of its pin a reader has to stop, because its clock may be
    /// behind by more than the limit.
    pub(crate) fn stop_sooner_ms(&self) -> u64 {
        let known = self.backend.clock().and_then(Clock::known);
        known.map_or(0, |ahead| (-CLOCK_LIMIT_MS - ahead.least).max(0) as u64)
    }
}
