//! The search part of a direct row write (`plans/oltp-vector.md`, section 2;
//! contract-w2 Addendum A, task X). The leader passes each row it is about to
//! write, and gets back the JSON to store and the `DirectWrite::search` to send
//! with it:
//!
//! - a table without search columns: the row as it is, `None`;
//! - a tombstone of a table with search columns: an empty `RowSearch`, as apply
//!   requires one on every row write of a search range;
//! - a row: its vector values leave the JSON and are named in column order,
//!   with their bytes as written (`search_put::split`).
//!
//! Apply derives the rest from what a write names (`RowWrite::plan`,
//! `EmbedApply.tla` `Write`, `RowBlobs.tla`): a named vector gets an `'x'`
//! record at the commit timestamp and the version's `blobs` reference it; a
//! vector column that is not named keeps its reference; an embedded column
//! whose source text changed, or a new row, gets a new source version and a
//! fresh `'e'` record, and loses its old vector and failure record; one whose
//! text is unchanged keeps all three.
//!
//! OD-2 (fx-oltp-direct 37139fd9): a row conflict commits the rows it read
//! unchanged. The stored row holds no vector, so its rewrite names none, and
//! apply keeps every `'x'` reference, the source versions and the `'e'` and
//! failure records (`vs18_an_unchanged_rewrite_names_no_vector`).
use super::schema::DirectTable;
use crate::{
    oltp::{
        mvcc::{planner::search_put, vector::RowSearch},
        pool::WorkerSharedResources,
    },
    protocol::{ProtocolError, Row},
};

/// The row to store and the search part of its write.
pub(super) type SearchWrite = (Option<Row>, Option<Box<RowSearch>>);

pub(super) fn build(
    shared: &WorkerSharedResources,
    table: &DirectTable,
    row: Option<Row>,
) -> Result<SearchWrite, ProtocolError> {
    let search = table.search.as_ref();
    match row {
        None => Ok((None, search.map(|_| Box::default()))),
        Some(mut row) => {
            let named = search_put::split(shared, search, &table.descriptor, &mut row)?;
            Ok((Some(row), named))
        }
    }
}

#[cfg(test)]
mod tests;
