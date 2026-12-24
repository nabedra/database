//! Pins that the reads of this server share.
//!
//! A pin is written in the head of its table, so two that are made at once make one of them start again,
//! and a table can take only some dozens in a second. Reads that arrive while a pin is being made wait for
//! the next one and all take it. It is made after they came, so they see everything that was saved before.
use crate::{
    engine::Engine,
    node::queue_runtime::{pin_at_one_moment, release_pin},
    protocol::ProtocolError,
    storage::{CatalogFence, ObjectStore, ReaderPin},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError, Weak},
};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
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

type Round = OnceCell<Result<Arc<dyn std::any::Any + Send + Sync>, ProtocolError>>;

/// The reads of the same tables.
#[derive(Default)]
struct Group {
    turn: AsyncMutex<()>,
    /// Pins that somebody waits for and nobody has begun to make.
    next: Mutex<Option<Arc<Round>>>,
}

#[derive(Default)]
pub(super) struct SharedPins(Mutex<BTreeMap<Vec<Uuid>, Weak<Group>>>);

impl SharedPins {
    pub(super) async fn pin<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        fence: CatalogFence,
        tables: Vec<Uuid>,
    ) -> Result<Arc<Pins<B>>, ProtocolError> {
        let group = {
            let mut groups = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            groups.retain(|_, group| group.strong_count() > 0);
            let known = groups.get(&tables).and_then(Weak::upgrade);
            known.unwrap_or_else(|| {
                let group = Arc::new(Group::default());
                groups.insert(tables.clone(), Arc::downgrade(&group));
                group
            })
        };
        let next = || group.next.lock().unwrap_or_else(PoisonError::into_inner);
        let round = Arc::clone(next().get_or_insert_with(Arc::default));
        let made = round.get_or_init(|| async {
            let _turn = group.turn.lock().await;
            {
                let mut next = next();
                if next.as_ref().is_some_and(|next| Arc::ptr_eq(next, &round)) {
                    *next = None;
                }
            }
            let pin = |table| {
                let id = nabedra_rt::ids::uuid_v4();
                engine.storage().pin_table_reader(table, fence, id)
            };
            let all = pin_at_one_moment(engine.storage(), &tables, pin).await?;
            let engine = engine.clone();
            Ok(Arc::new(Pins { engine, all }) as Arc<_>)
        });
        let made: Arc<dyn std::any::Any + Send + Sync> = made.await.clone()?;
        Ok(made.downcast().expect("one server has one kind of storage"))
    }
}
