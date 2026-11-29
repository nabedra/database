//! `search.toml`: flat `key = value` lines (strings, integers, booleans, string arrays), `#`
//! comments. The `toml` crate is only in the `cache` feature, so the worker reads this subset itself.
//!
//! ```toml
//! bootstrap = "worker.json" # protected enrollment, Control peers and TLS paths
//! catalog = "b1bc…"          # Catalog group id
//! worker_id = "7f0d…"        # this worker's enrollment id
//! database = "app"
//! zone = "eu-west-1a"
//! data_dir = "/var/lib/nabedra/search"   # checkpoints; omit for none
//! tables = ["5b1e…", "9c2a…"]
//! cores = 4
//! budget_bytes = 8589934592
//! ```
use std::{path::PathBuf, time::Duration};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Config {
    pub bootstrap: Option<PathBuf>,
    pub catalog: Option<Uuid>,
    pub worker_id: Uuid,
    pub database: String,
    pub zone: String,
    pub data_dir: Option<PathBuf>,
    pub tables: Vec<Uuid>,
    pub cores: usize,
    pub pin_cores: bool,
    pub budget_bytes: u64,
    pub retain_ms: u64,
    /// A barrier RPC with no reply by then is sent again under a new identity.
    pub barrier_retry: Duration,
    /// Assignment polls and heartbeats.
    pub poll: Duration,
    /// Checkpoints of every table.
    pub checkpoint: Duration,
    /// A voter this far behind the best one seen is left for another.
    pub lag_entries: u64,
    /// Bytes all replies on the SearchQuery lane hold at once; each holds only its own size.
    pub reply_bytes: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            bootstrap: None,
            catalog: None,
            worker_id: Uuid::nil(),
            database: String::new(),
            zone: String::new(),
            data_dir: None,
            tables: Vec::new(),
            cores: 1,
            pin_cores: false,
            budget_bytes: 1 << 30,
            retain_ms: nabedra_vector::worker::RETAIN_MS,
            barrier_retry: Duration::from_millis(500),
            poll: Duration::from_secs(1),
            checkpoint: Duration::from_secs(60),
            lag_entries: 1024,
            reply_bytes: 64 << 20,
        }
    }
}

const MAX_BYTES: usize = 64 * 1024;
const MAX_TABLES: usize = 4096;

enum Item {
    Str(String),
    Int(u64),
    Bool(bool),
    List(Vec<String>),
}

fn string(v: &str) -> Option<String> {
    let inner = v.strip_prefix('"')?.strip_suffix('"')?;
    (!inner.contains(['"', '\\'])).then(|| inner.to_owned())
}

fn item(v: &str) -> Option<Item> {
    let v = v.trim();
    if let Some(list) = v.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
        let parts = list.split(',').map(str::trim).filter(|p| !p.is_empty());
        return parts
            .map(string)
            .collect::<Option<Vec<_>>>()
            .map(Item::List);
    }
    match v {
        "true" => Some(Item::Bool(true)),
        "false" => Some(Item::Bool(false)),
        _ => string(v)
            .map(Item::Str)
            .or_else(|| v.replace('_', "").parse().ok().map(Item::Int)),
    }
}

impl Config {
    pub(crate) fn parse(text: &str) -> Result<Config, &'static str> {
        if text.len() > MAX_BYTES {
            return Err("the search worker configuration is too large");
        }
        let mut c = Config::default();
        let ms = |n: u64| Duration::from_millis(n);
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if line.is_empty() {
                continue;
            }
            let (key, value) = line
                .split_once('=')
                .ok_or("a configuration line is not key = value")?;
            let value = item(value)
                .ok_or("a configuration value is not a string, integer, boolean or list")?;
            let uuid = |s: &str| Uuid::parse_str(s).map_err(|_| "a configuration id is not a UUID");
            match (key.trim(), value) {
                ("bootstrap", Item::Str(s)) => c.bootstrap = Some(PathBuf::from(s)),
                ("catalog", Item::Str(s)) => c.catalog = Some(uuid(&s)?),
                ("worker_id", Item::Str(s)) => c.worker_id = uuid(&s)?,
                ("database", Item::Str(s)) => c.database = s,
                ("zone", Item::Str(s)) => c.zone = s,
                ("data_dir", Item::Str(s)) => c.data_dir = Some(PathBuf::from(s)),
                ("tables", Item::List(l)) if l.len() <= MAX_TABLES => {
                    c.tables = l.iter().map(|s| uuid(s)).collect::<Result<_, _>>()?
                }
                ("cores", Item::Int(n)) if (1..=1024).contains(&n) => c.cores = n as usize,
                ("pin_cores", Item::Bool(b)) => c.pin_cores = b,
                ("budget_bytes", Item::Int(n)) => c.budget_bytes = n,
                ("retain_ms", Item::Int(n)) => c.retain_ms = n,
                ("barrier_retry_ms", Item::Int(n)) if n > 0 => c.barrier_retry = ms(n),
                ("poll_ms", Item::Int(n)) if n > 0 => c.poll = ms(n),
                ("checkpoint_ms", Item::Int(n)) if n > 0 => c.checkpoint = ms(n),
                ("lag_entries", Item::Int(n)) => c.lag_entries = n,
                ("reply_bytes", Item::Int(n)) if (1 << 20..=1 << 31).contains(&n) => {
                    c.reply_bytes = n as usize
                }
                _ => return Err("unknown or invalid key in the search worker configuration"),
            }
        }
        if c.worker_id.is_nil() || c.database.is_empty() {
            return Err("the search worker configuration needs worker_id and database");
        }
        Ok(c)
    }
}
