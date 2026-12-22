//! The machines of an OLAP database: one program that takes queries, works on them and lets other
//! machines in.
//!
//! `cluster/machines.json` in the bucket lists the machines with their public keys, and it alone
//! decides who belongs to the database. SWIM ([`nabedra_swim`]) says who answers, so who gets
//! work. Every machine listens on one port: [`door`] sends each connection to the API, the worker
//! or the machine itself. Machines talk through TLS with their own keys ([`tls`]).
mod commands;
pub(crate) mod directory;
pub(crate) mod door;
mod files;
mod host;
pub(crate) mod identity;
mod join;
mod measure;
pub(crate) mod members;
pub(crate) mod serve;
pub(crate) mod tls;
mod token;

pub use commands::{Command, run};

use std::fmt;

/// Why something did not work and what to do about it, for a person to read. It never holds a
/// token or a key.
#[derive(Debug)]
pub(crate) struct Failure(pub(crate) String);

impl Failure {
    fn new(text: &str) -> Self {
        Self(text.into())
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

pub(crate) type Outcome<T> = Result<T, Failure>;

fn hex(bytes: &[u8]) -> String {
    crate::node::http::hex(bytes)
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}
