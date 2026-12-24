//! The functions and operators of the OLAP engine, over Arrow batches.
//!
//! No network, no bucket and no threads of its own: the caller gives batches, memory and a
//! directory for temporary files, so this crate can be compared alone with DuckDB and PySpark.

mod error;
pub mod functions;
pub mod operators;

pub use error::{Error, Resource, Result};
