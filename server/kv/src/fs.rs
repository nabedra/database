//! The filesystem seam. It lives in `nabedra_rt::fs` so server code and the simulator can
//! share it; every `nabedra_kv::fs::...` and `crate::fs::...` path keeps working through
//! this re-export.
//!
//! A sync that returns an error must never be retried: the engine latches
//! [`crate::Error::RecoveryRequired`].

pub use nabedra_rt::fs::*;
