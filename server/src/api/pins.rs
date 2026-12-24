//! Pins that the reads of this server share.
//!
//! A pin is written in the head of its table, so two that are made at once make one of them start again,
//! a table can take only some dozens in a second, and a bucket that is slow to write makes reads wait.
//! So a pin stays for a moment after its last read, and the next read takes it when the head says that the
//! table is still the same. Reads that arrive while the head is being read or a pin made wait for the next
//! look and all take what it finds. It looks after they came, so they see everything that was saved before.
use crate::{
    engine::Engine,
    node::queue_runtime::{pin_at_one_moment, release_pin},
    protocol::ProtocolError,
    storage::{CatalogFence, ObjectStore, ReaderPin, Storage, TableHeadState},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, OnceCell},
    time::Instant,
};
use uuid::Uuid;

/// Pins of all the tables of a read. The last read that has them gives them back.
pub(super) struct Pins<B: ObjectStore + 'static> {
    engine: Engine<B>,
    pub all: Vec<ReaderPin>,
}

impl<B: ObjectStore + 'static> Pins<B> {
    pub(super) async fn release(self: Arc<Self>) {
        if let Some(mut last) = Arc::into_inner(self) {
            let all = std::mem::take(&mut last.all);
            release(&last.engine, all).await;
        }
    }
}

async fn release<B: ObjectStore>(engine: &Engine<B>, all: Vec<ReaderPin>) {
    for pin in all {
        let table = pin.snapshot().descriptor.id;
        release_pin(engine.storage(), table, pin.pin_id()).await;
    }
}

/// For a read that ended on its way. Without a runtime the pins end by themselves.
impl<B: ObjectStore + 'static> Drop for Pins<B> {
    fn drop(&mut self) {
        let all = std::mem::take(&mut self.all);
        if !all.is_empty() && tokio::runtime::Handle::try_current().is_ok() {
            let engine = self.engine.clone();
            nabedra_rt::task::spawn(async move { release(&engine, all).await });
        }
    }
}

/// How long pins stay when nobody reads.
const LINGER: Duration = Duration::from_secs(5);
/// From this age on new ones are made for the next reads, and up to this age they are taken meanwhile. A pin
/// lasts for a minute, and whoever reads for longer extends it.
const RENEW: Duration = Duration::from_secs(10);
const OLD: Duration = Duration::from_secs(35);
/// Sets of tables whose pins stay.
const SETS: usize = 256;

type AnyPins = Arc<dyn std::any::Any + Send + Sync>;
type Round = OnceCell<Result<AnyPins, ProtocolError>>;

/// The reads of the same tables.
#[derive(Default)]
struct Group {
    turn: AsyncMutex<()>,
    /// Pins that somebody waits for and nobody has begun to look for.
    next: Mutex<Option<Arc<Round>>>,
}

/// The last pins of some tables.
struct Last {
    pins: AnyPins,
    made: Instant,
    used: Instant,
    renewing: bool,
}

#[derive(Default)]
struct Kept {
    sets: BTreeMap<Vec<Uuid>, Last>,
    closed: bool,
}

#[derive(Default)]
pub(super) struct SharedPins {
    groups: Mutex<BTreeMap<Vec<Uuid>, Weak<Group>>>,
    kept: Arc<Mutex<Kept>>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl SharedPins {
    pub(super) async fn pin<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        fence: CatalogFence,
        tables: Vec<Uuid>,
    ) -> Result<Arc<Pins<B>>, ProtocolError> {
        let group = {
            let mut groups = locked(&self.groups);
            groups.retain(|_, group| group.strong_count() > 0);
            let known = groups.get(&tables).and_then(Weak::upgrade);
            known.unwrap_or_else(|| {
                let group = Arc::new(Group::default());
                groups.insert(tables.clone(), Arc::downgrade(&group));
                group
            })
        };
        let round = Arc::clone(locked(&group.next).get_or_insert_with(Arc::default));
        let made = round.get_or_init(|| async {
            let _turn = group.turn.lock().await;
            {
                let mut next = locked(&group.next);
                if next.as_ref().is_some_and(|next| Arc::ptr_eq(next, &round)) {
                    *next = None;
                }
            }
            if let Some(pins) = self.held(engine, fence, &tables).await {
                return Ok(pins as AnyPins);
            }
            let pins = make(engine, fence, &tables).await?;
            keep(&self.kept, &tables, &pins);
            Ok(pins as AnyPins)
        });
        Ok(typed(made.await.clone()?))
    }

    /// The pins that are held already, when they are what a new look finds.
    async fn held<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        fence: CatalogFence,
        tables: &[Uuid],
    ) -> Option<Arc<Pins<B>>> {
        let now = nabedra_rt::time::now();
        let pins: Arc<Pins<B>> = {
            let kept = locked(&self.kept);
            let last = kept.sets.get(tables)?;
            (now - last.made < OLD).then(|| typed(Arc::clone(&last.pins)))?
        };
        if !same(engine.storage(), fence, &pins.all).await {
            return None;
        }
        let mut kept = locked(&self.kept);
        let last = kept.sets.get_mut(tables)?;
        last.used = nabedra_rt::time::now();
        if now - last.made > RENEW && !last.renewing {
            last.renewing = true;
            let (engine, tables, kept) = (engine.clone(), tables.to_vec(), self.kept.clone());
            nabedra_rt::task::spawn(async move {
                match make(&engine, fence, &tables).await {
                    Ok(pins) => keep(&kept, &tables, &pins),
                    Err(_) => {
                        if let Some(last) = locked(&kept).sets.get_mut(&tables) {
                            last.renewing = false;
                        }
                    }
                }
            });
        }
        Some(pins)
    }

    /// Gives back the pins that nobody reads with. The others go with their reads.
    pub(super) async fn close<B: ObjectStore + 'static>(&self) {
        let sets = {
            let mut kept = locked(&self.kept);
            kept.closed = true;
            std::mem::take(&mut kept.sets)
        };
        for last in sets.into_values() {
            typed::<B>(last.pins).release().await;
        }
    }
}

fn typed<B: ObjectStore + 'static>(pins: AnyPins) -> Arc<Pins<B>> {
    pins.downcast().expect("one server has one kind of storage")
}

async fn make<B: ObjectStore + 'static>(
    engine: &Engine<B>,
    fence: CatalogFence,
    tables: &[Uuid],
) -> Result<Arc<Pins<B>>, ProtocolError> {
    let pin = |table| {
        let id = nabedra_rt::ids::uuid_v4();
        engine.storage().pin_table_reader(table, fence, id)
    };
    let all = pin_at_one_moment(engine.storage(), tables, pin).await?;
    let engine = engine.clone();
    Ok(Arc::new(Pins { engine, all }))
}

/// Whether the tables are now what these pins have, all at one moment.
async fn same<B: ObjectStore>(
    storage: &Storage<B>,
    fence: CatalogFence,
    pins: &[ReaderPin],
) -> bool {
    let look = || async {
        let heads = pins.iter().map(|pin| async {
            let head = storage.load_table_head(pin.snapshot().descriptor.id).await;
            let head = head.ok()?;
            let same = head.state() != TableHeadState::Retired
                && head.fence() == fence
                && head.snapshot() == pin.snapshot()
                && head.reader_pins().any(|one| one == pin.pin_id());
            same.then(|| head.decision_head())
        });
        let heads = futures_util::future::join_all(heads).await;
        heads.into_iter().collect::<Option<Vec<_>>>()
    };
    match look().await {
        None => false,
        Some(_) if pins.len() == 1 => true,
        // One whose last change is the same in both looks didn't change between them, and all the first
        // looks came before all the second ones.
        first => look().await == first,
    }
}

/// Keeps pins for the next reads, until nobody has taken them for a moment.
fn keep<B: ObjectStore + 'static>(kept: &Arc<Mutex<Kept>>, tables: &[Uuid], pins: &Arc<Pins<B>>) {
    let now = nabedra_rt::time::now();
    let pins: AnyPins = Arc::clone(pins) as _;
    let last = Last {
        pins: Arc::clone(&pins),
        made: now,
        used: now,
        renewing: false,
    };
    // What was there is dropped after the lock is given back.
    let _before = {
        let mut kept = locked(kept);
        if kept.closed || kept.sets.len() >= SETS && !kept.sets.contains_key(tables) {
            return;
        }
        kept.sets.insert(tables.to_vec(), last)
    };
    let (kept, tables, pins) = (Arc::clone(kept), tables.to_vec(), Arc::downgrade(&pins));
    nabedra_rt::task::spawn(async move {
        let mut until = now + LINGER;
        loop {
            nabedra_rt::time::sleep_until(until).await;
            let _gone = {
                let mut kept = locked(&kept);
                match kept.sets.get(&tables) {
                    Some(last) if std::ptr::addr_eq(Arc::as_ptr(&last.pins), pins.as_ptr()) => {
                        until = last.used + LINGER;
                        if until > nabedra_rt::time::now() {
                            continue;
                        }
                        kept.sets.remove(&tables)
                    }
                    _ => None,
                }
            };
            break;
        }
    });
}
