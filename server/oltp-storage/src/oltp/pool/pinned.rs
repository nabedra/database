//! A pinned engine view of one group: every read of it sees the same applied
//! state however long it is held (search images, contract-w2 2.3). It keeps the
//! store's versions of that moment, so its holder bounds its lifetime.
use super::*;
use nabedra_oltp_types::owned::{OwnedCommand, OwnedPayload};

pub struct PinnedView {
    group: GroupStore,
    snapshot: Arc<Snapshot>,
}
impl GroupStore {
    /// Pins the store's current view of this group.
    pub fn pin_view(&self) -> Result<PinnedView, ProtocolError> {
        self.pool().healthy()?;
        Ok(PinnedView {
            group: self.clone(),
            snapshot: Arc::new(self.pool().snapshot()),
        })
    }
}
impl PinnedView {
    pub fn group(&self) -> &GroupStore {
        &self.group
    }
    /// `GroupStore::read_owned` over the pinned view.
    pub(crate) async fn read_owned<D: OwnedPayload>(
        &self,
        budget: TransactionBudget,
        owner: Arc<ScratchLease>,
        work: impl FnOnce(
            &mut GroupRead<'_>,
            Arc<ScratchLease>,
        ) -> Result<OwnedCommand<D>, ProtocolError>
        + Send
        + 'static,
    ) -> Result<OwnedCommand<D>, ProtocolError> {
        self.read(budget, move |view| {
            let result = work(view, owner)?;
            result.ensure_charged()?;
            Ok(result)
        })
        .await
    }
    /// A read of fixed-size facts over the pinned view (no output bytes).
    pub(crate) async fn read<T: Send + 'static>(
        &self,
        budget: TransactionBudget,
        work: impl FnOnce(&mut GroupRead<'_>) -> Result<T, ProtocolError> + Send + 'static,
    ) -> Result<T, ProtocolError> {
        let group = self.group.clone();
        let output = group
            .resources()
            .reply_budget(ExecutionClass::Control, 0)
            .await?;
        let prepared = group.resources().prepare(group.execution_class()).await?;
        let budget = TransactionBudget {
            output_bytes: 0,
            ..budget
        };
        let (scratch, _batch, output) = prepared.buffers(budget, output).await?;
        let snapshot = self.snapshot.clone();
        prepared
            .execute(0, 0, move || {
                group.pool().healthy()?;
                let prefix = group.prefix(&snapshot, false)?;
                let mut read = GroupRead {
                    snapshot: &snapshot,
                    prefix,
                    scratch,
                    output,
                    key_buffer: KeyBuffer::default(),
                };
                work(&mut read)
            })
            .await
    }
}
