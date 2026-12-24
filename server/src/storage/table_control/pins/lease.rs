//! How long a query may read what it has pinned.
//!
//! The pin of a query names the time when it ends. Whoever runs the query extends it for as long as
//! the query goes on, and clean-up waits for that time plus the clock margin, whoever looks alive.
//! So a reader has to stop at the end by its own clock, also after it was frozen in the middle.
use super::*;
use crate::node::queue_runtime::now_ms;
use std::{
    future::Future,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::Duration,
};

/// How long a pin of a query holds without an extension.
pub(crate) const READER_PIN_MS: u64 = 60_000;
/// Extend a pin that ends sooner than this.
pub(crate) const EXTEND_BELOW_MS: u64 = 40_000;
/// A reader that does not extend the pin itself looks for a later end from here on.
const LOOK_BELOW_MS: u64 = 20_000;
/// How long to wait after an extension that failed.
const EXTEND_RETRY: Duration = Duration::from_secs(2);

/// A pin that somebody has to extend, and when it ends if nobody does.
#[derive(Clone, Copy, Debug)]
pub(crate) struct HeldPin {
    pub(crate) table: Uuid,
    pub(crate) pin: Uuid,
    pub(crate) end: u64,
}
impl ReaderPin {
    pub(crate) fn held(&self) -> Option<HeldPin> {
        Some(HeldPin {
            table: self.snapshot.descriptor.id,
            pin: self.pin_id,
            end: self.expires_at?,
        })
    }
}

/// The end by both clocks. A wall clock that is set back does not make it later.
#[derive(Clone, Copy)]
struct End {
    wall: u64,
    monotonic: tokio::time::Instant,
}
impl End {
    fn at(wall: u64) -> Self {
        let left = Duration::from_millis(wall.saturating_sub(now_ms()));
        Self {
            wall,
            monotonic: nabedra_rt::time::now() + left,
        }
    }
    fn left(self) -> u64 {
        let monotonic = self
            .monotonic
            .saturating_duration_since(nabedra_rt::time::now())
            .as_millis() as u64;
        self.wall.saturating_sub(now_ms()).min(monotonic)
    }
}

/// The reads of one pinned table through one handle of the storage.
struct PinLease {
    table: Uuid,
    pin: Uuid,
    data: String,
    end: Mutex<End>,
}
impl PinLease {
    fn left(&self) -> u64 {
        self.end.lock().unwrap().left()
    }
}

/// The pins that the reads through one handle of the storage hold on to, one for each table.
#[derive(Default)]
pub(crate) struct PinLeases {
    held: Mutex<Vec<Arc<PinLease>>>,
    ended: AtomicBool,
}
impl PinLeases {
    /// The one that the file of a table belongs to.
    fn of(&self, key: &ObjectKey) -> Option<Arc<PinLease>> {
        let held = self.held.lock().unwrap();
        held.iter()
            .find(|lease| key.as_str().starts_with(&lease.data))
            .cloned()
    }
    fn ended(&self) -> StorageError {
        self.ended.store(true, Ordering::Release);
        StorageError::PinEnded
    }
}

impl<B: ObjectStore> Storage<B> {
    /// A handle whose reads of the pinned tables stop when their pins end. It follows the extensions
    /// that whoever runs the query makes.
    pub(crate) fn following(&self, pins: &[ReaderPin]) -> Self {
        let followed = Self {
            backend: self.backend.clone(),
            namespace: self.namespace.clone(),
            index_cache: Default::default(),
            name_stage_witnesses: Default::default(),
            leases: Default::default(),
            #[cfg(feature = "olap")]
            disk: self.disk.clone(),
        };
        followed.follow(pins);
        followed
    }

    /// From now on the reads through this handle hold on to these pins, which keep the same files as
    /// the ones before.
    pub(crate) fn follow(&self, pins: &[ReaderPin]) {
        let mut held = self.leases.held.lock().unwrap();
        for pin in pins {
            let table = pin.snapshot.descriptor.id;
            held.retain(|lease| lease.table != table);
            if let Some(end) = pin.expires_at {
                let end = end.saturating_sub(self.stop_sooner_ms());
                held.push(Arc::new(PinLease {
                    table,
                    pin: pin.pin_id,
                    data: data_prefix(table),
                    end: Mutex::new(End::at(end)),
                }));
            }
        }
    }

    /// Before a read of `key`: whether its pin still holds.
    pub(in crate::storage) async fn check_lease(
        &self,
        key: &ObjectKey,
    ) -> Result<(), StorageError> {
        let Some(lease) = self.leases.of(key) else {
            return Ok(());
        };
        if lease.left() > LOOK_BELOW_MS {
            return Ok(());
        }
        let looked = self.reader_pin_end(lease.table, lease.pin).await;
        if let Ok(end) = looked {
            let end = end.saturating_sub(self.stop_sooner_ms());
            let mut held = lease.end.lock().unwrap();
            if end > held.wall {
                *held = End::at(end);
            }
        }
        if lease.left() == 0 || looked == Err(StorageError::PinEnded) {
            return Err(self.leases.ended());
        }
        Ok(())
    }

    /// Whether a read through this handle came too late.
    #[cfg(all(test, feature = "sim"))]
    pub(crate) fn pin_ended(&self) -> bool {
        self.leases.ended.load(Ordering::Acquire)
    }

    /// After a query failed: whether one of its pins has ended, whichever machine read.
    pub(crate) async fn any_ended(&self, pins: impl IntoIterator<Item = HeldPin>) -> bool {
        for held in pins {
            match self.reader_pin_end(held.table, held.pin).await {
                Ok(end) if end.max(held.end) > now_ms() + self.stop_sooner_ms() => {}
                Ok(_) | Err(StorageError::PinEnded) => return true,
                Err(_) => {}
            }
        }
        false
    }

    /// After a read of `key` failed: a file that is gone after the end of the pin is no damage.
    pub(in crate::storage) fn lease_error(
        &self,
        key: &ObjectKey,
        error: StorageError,
    ) -> StorageError {
        match self.leases.of(key) {
            Some(lease) if lease.left() == 0 => self.leases.ended(),
            _ => error,
        }
    }

    /// The end that was extended last. `PinEnded` once clean-up has closed the pin.
    async fn reader_pin_end(&self, table: Uuid, pin: Uuid) -> Result<u64, StorageError> {
        // Boxed: this read runs inside another read.
        let (state, _) =
            Box::pin(self.read_stream_pin_activity(&ObjectKey::stream_pin_activity(table, pin)))
                .await?;
        if state.terminal {
            return Err(StorageError::PinEnded);
        }
        Ok(state.until.unwrap_or(0))
    }

    /// Moves the end of a query's pin. Clean-up closes a pin with a conditional write of the same
    /// object, so either this comes first and the files stay, or it fails.
    pub(crate) async fn extend_reader_pin(
        &self,
        table: Uuid,
        pin: Uuid,
    ) -> Result<u64, StorageError> {
        self.check_clock()?;
        let until = now_ms()
            .checked_add(READER_PIN_MS)
            .ok_or(StorageError::LimitExceeded)?;
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                if state.terminal || state.protection.is_some() {
                    return Err(StorageError::PinEnded);
                }
                if state.until >= Some(until) {
                    return Ok(false);
                }
                state.until = Some(until);
                Ok(true)
            })
            .await?;
        state.until.ok_or(StorageError::InvalidCatalog)
    }

    /// Extends pins for as long as it is polled. Returns when one of them can't be extended any more.
    async fn extend_all(&self, pins: &[HeldPin], end: &Mutex<End>) {
        loop {
            let left = end.lock().unwrap().left();
            nabedra_rt::time::sleep(Duration::from_millis(left.saturating_sub(EXTEND_BELOW_MS)))
                .await;
            let extend = pins
                .iter()
                .map(|held| self.extend_reader_pin(held.table, held.pin));
            match futures_util::future::try_join_all(extend).await {
                Ok(ends) => {
                    let next = ends.into_iter().min().expect("there are pins");
                    let next = next.saturating_sub(self.stop_sooner_ms());
                    *end.lock().unwrap() = End::at(next);
                }
                Err(StorageError::PinEnded) => return,
                Err(_) if end.lock().unwrap().left() == 0 => return,
                Err(_) => nabedra_rt::time::sleep(EXTEND_RETRY).await,
            }
        }
    }

    /// Runs a query and extends its pins meanwhile. The query does not go on past their end.
    pub(crate) async fn while_pinned<T>(
        &self,
        pins: impl IntoIterator<Item = HeldPin>,
        query: impl Future<Output = T>,
    ) -> Result<T, StorageError> {
        let pins: Vec<_> = pins.into_iter().collect();
        let Some(first) = pins.iter().map(|pin| pin.end).min() else {
            return Ok(query.await);
        };
        let first = first.saturating_sub(self.stop_sooner_ms());
        let end = Mutex::new(End::at(first));
        let mut extend = pin!(self.extend_all(&pins, &end));
        let mut query = pin!(query);
        std::future::poll_fn(|cx| {
            if extend.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(StorageError::PinEnded));
            }
            // Frozen past the end: nothing is read before the extension has succeeded.
            if end.lock().unwrap().left() == 0 {
                return Poll::Pending;
            }
            query.as_mut().poll(cx).map(Ok)
        })
        .await
    }

    /// Runs a write that reads pinned tables, and extends their pins meanwhile. Its reads go through a
    /// handle that follows the pins, so they stop at the end. The write itself is not cut off: it can
    /// be about to publish what it has read in time.
    pub(crate) async fn while_extending<T>(
        &self,
        pins: &[ReaderPin],
        write: impl Future<Output = T>,
    ) -> T {
        let pins: Vec<_> = pins.iter().filter_map(ReaderPin::held).collect();
        let Some(first) = pins.iter().map(|pin| pin.end).min() else {
            return write.await;
        };
        let first = first.saturating_sub(self.stop_sooner_ms());
        let end = Mutex::new(End::at(first));
        let mut write = pin!(write);
        tokio::select! {
            done = &mut write => done,
            () = self.extend_all(&pins, &end) => write.await,
        }
    }
}
