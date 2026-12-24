//! Who has what, without asking anybody.
//!
//! Every machine has a mark for every name, which all machines calculate the same way. The machine
//! with the highest mark is the home of the name, and the next ones stand in for it. A machine that
//! joins takes only what it has the highest mark for, and what a machine leaves goes to all the others.
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// The machines with the home of `name` first and then those that stand in for it, in order.
pub(crate) fn ranked<T>(name: &[u8], machines: impl IntoIterator<Item = (Uuid, T)>) -> Vec<T> {
    let name: [u8; 32] = Sha256::digest(name).into();
    let mut marked: Vec<_> = (machines.into_iter())
        .map(|(id, machine)| {
            let mark = Sha256::new().chain_update(name).chain_update(id).finalize();
            let mark: [u8; 32] = mark.into();
            (std::cmp::Reverse(mark), machine)
        })
        .collect();
    marked.sort_unstable_by_key(|(mark, _)| *mark);
    marked.into_iter().map(|(_, machine)| machine).collect()
}
