//! Operators over batches: total, join, sort, rank, distinct and their temporary files.
//!
//! An operator takes [`Rows`] and gives [`Rows`]. It refuses wrong types when it is made and reads
//! nothing until the first batch is asked for. Columns are positions, and expressions are columns
//! the caller has already computed.
//!
//! The caller gives a [`Space`]: the memory it has to ask for and the disk it may use. When memory
//! is refused, the operator writes what it holds as Arrow IPC and goes on. It always works on a few
//! batches at a time without asking, about 4 MB, or one row when a row is larger than that.
//!
//! The same rows with the same answers from [`Memory`] give the same batches. Totals and `distinct`
//! come out in the order of their keys, whatever the memory and the order of the input.

mod exact;
mod frame;
mod join;
mod key;
mod least;
mod limit;
mod measure;
mod memory;
mod order;
mod rows;
mod run;
mod sketch;
mod sort;
mod table;
mod total;
mod values;
mod window;

pub use join::{Built, Condition, How, Join, Lookup};
pub use key::By;
pub use limit::{limit, limit_per};
pub use memory::{Disk, Held, Memory, Space};
pub use rows::{Rows, distinct, divide, explode, held_bytes, union};
pub use run::{Keeper, Kept, merge};
pub use sort::sort;
pub use total::{Function, Total};
pub use window::{Last, Over, Window, WindowFunction};

/// Rows of a batch that leaves an operator.
const BATCH: usize = 8192;
/// Bytes after which a batch that leaves an operator is cut, unless one row is larger.
const BATCH_BYTES: usize = 4 << 20;
/// Bytes of a batch in a temporary file, unless one row is larger.
const PIECE_BYTES: usize = 256 << 10;
/// Text in one array is addressed with 32 bits. Columns are cut before they get there.
const TEXT_LIMIT: usize = 1 << 30;
