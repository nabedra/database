//! Files that other systems wrote and that lie in a bucket: which ones a path means, their columns and
//! their rows.
//!
//! [`Outside::open`] lists the files once. Every read asks for the file as it was then, so a query never
//! sees half of a change: it fails instead.
mod csv;
mod describe;
mod entire;
mod folder;
mod json;
mod lines;
mod paths;
mod text;
mod texts;

pub(crate) use describe::{describe, wider};
pub use entire::count_text;
pub(crate) use folder::Folder;
pub(crate) use lines::{Ask, Chunks, Packed, Part, READING_BYTES, Wait, beginning, lines_before};
pub(crate) use paths::{Path, prepare};
pub(crate) use text::{TextFile, TextSource};
pub(crate) use texts::relaxed;

use crate::{
    columns::invalid,
    protocol::{
        ColumnType, ErrorCode, Outcome, ProtocolError, Schema, TableDescriptor, TableFormat,
    },
    storage::outside::{self, Failure, Found},
};
use nabedra_protocol::plan::{BadRows, FileFormat, Files};
use paths::{Pattern, has_hidden};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};
use uuid::Uuid;

/// A query lists them all before it reads one.
const MOST_FILES: usize = 100_000;
/// Bad rows whose place is told.
const TOLD_ROWS: usize = 5;
/// What one file takes in memory before it is read.
const FILE_BYTES: usize = 256;

/// Files that have line breaks in their values, as far as this server knows.
static WHOLE: Mutex<BTreeSet<[u8; 16]>> = Mutex::new(BTreeSet::new());
const MOST_WHOLE: usize = 4096;

/// The files of a path, as they were at one moment.
pub(crate) struct Outside {
    pub spec: Files,
    pub files: Vec<Found>,
    /// Changes when any of the files does.
    pub digest: [u8; 32],
    path: Path,
    client: outside::Outside,
    runtime: tokio::runtime::Handle,
    skipped: Mutex<Skipped>,
    /// A file turned out to be one that can't be divided, and nobody ran the query again yet.
    divided: AtomicBool,
}

/// Rows that couldn't be read and were left out.
#[derive(Default)]
struct Skipped {
    count: u64,
    first: Vec<Bad>,
    /// Lines of the parts of files that were read to their end.
    lines: BTreeMap<(usize, usize), u64>,
}

/// A row that couldn't be read.
pub(crate) struct Bad {
    pub file: usize,
    pub part: usize,
    /// Its line, or its number in a Parquet file, from 1 on in its part.
    pub line: u64,
    pub problem: String,
}

/// The ID that a source has among the tables of a query.
pub(crate) fn id_of(files: &Files) -> Uuid {
    let digest: [u8; 32] = Sha256::digest(format!("{files:?}").as_bytes()).into();
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(id).into_uuid()
}

fn unavailable(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageUnavailable, message, Outcome::NotApplied)
}

/// Why a bucket or a file can't be used.
pub(crate) fn refused(failure: Failure, name: &str) -> ProtocolError {
    match failure {
        Failure::NotFound => ProtocolError::new(
            ErrorCode::NotFound,
            format!("{name} isn't there"),
            Outcome::NotApplied,
        ),
        Failure::Denied => invalid(format!(
            "the server's own identity may not use {name}. Its policy in the bucket has to allow it"
        )),
        Failure::Changed => ProtocolError::new(
            ErrorCode::Conflict,
            format!("{name} changed while it was read. Run the query again"),
            Outcome::NotApplied,
        ),
        Failure::Unavailable => unavailable(format!("{name} can't be read from the bucket now")),
    }
}

pub(crate) async fn connect() -> Result<outside::Outside, ProtocolError> {
    outside::Outside::connect().await.map_err(|_| {
        unavailable("this server has no identity or no region to reach other buckets with")
    })
}

impl Outside {
    /// Lists the files that a path means now.
    pub async fn open(spec: &Files) -> Result<Self, ProtocolError> {
        let path = Path::parse(&spec.path)?;
        let client = connect().await?;
        let files = list(&client, &path, &spec.path).await?;
        Ok(Self::of(spec.clone(), files, path, client))
    }

    fn of(spec: Files, files: Vec<Found>, path: Path, client: outside::Outside) -> Self {
        let mut digest = Sha256::new();
        for file in &files {
            digest.update(identity(&path.bucket, file));
        }
        Self {
            spec,
            files,
            digest: digest.finalize().into(),
            path,
            client,
            runtime: tokio::runtime::Handle::current(),
            skipped: Mutex::default(),
            divided: AtomicBool::new(false),
        }
    }

    /// Only the files that `keep` wants, by what identifies each: its name and its version.
    pub fn retain(self, mut keep: impl FnMut([u8; 16]) -> bool) -> Self {
        let mut files = self.files;
        files.retain(|file| keep(identity(&self.path.bucket, file)));
        Self::of(self.spec, files, self.path, self.client)
    }

    pub fn identities(&self) -> Vec<[u8; 16]> {
        let each = self.files.iter();
        each.map(|file| identity(&self.path.bucket, file)).collect()
    }

    /// What its list takes in memory.
    pub fn memory(&self) -> u64 {
        (self.files.len() * FILE_BYTES) as u64
    }

    pub fn name(&self, file: usize) -> String {
        format!("s3://{}/{}", self.path.bucket, self.files[file].key)
    }

    /// The same as a table, for the steps that look only at columns.
    pub fn table(&self) -> Result<TableDescriptor, ProtocolError> {
        let mut columns: Vec<_> = self
            .spec
            .columns
            .iter()
            .map(|(name, one)| (name.clone(), one.ty.clone()))
            .collect();
        let mut nullable: BTreeSet<_> = self
            .spec
            .columns
            .iter()
            .filter(|(_, one)| one.nullable)
            .map(|(name, _)| name.clone())
            .collect();
        if self.spec.bad_rows == BadRows::Keep {
            columns.push(("bad_row".into(), ColumnType::Utf8));
            nullable.insert("bad_row".into());
        }
        let mut schema = Schema::default();
        for (name, ty) in columns {
            if schema.insert(name, ty).is_some() {
                return Err(invalid("two columns of the files have the same name"));
            }
        }
        Ok(TableDescriptor {
            id: id_of(&self.spec),
            name: self.spec.path.clone(),
            key: String::new(),
            format: TableFormat::Parquet,
            nullable_columns: nullable,
            column_ids: BTreeMap::new(),
            schema,
        })
    }

    /// About how many rows there are, by the size of the files.
    pub fn expected_rows(&self) -> u64 {
        let bytes: u64 = self.files.iter().map(|file| file.size).sum();
        let columns = self.spec.columns.len() as u64;
        let each = match self.spec.format {
            FileFormat::Parquet => 4 * columns,
            FileFormat::Csv => 8 * columns,
            FileFormat::Json => 20 * columns,
        };
        bytes / each.max(1)
    }

    /// Asks for bytes of a file, on the threads that wait for the network.
    pub fn ask(&self, file: usize, range: Range<u64>) -> Wait {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let (client, bucket) = (self.client.clone(), self.path.bucket.clone());
        let (found, name) = (self.files[file].clone(), self.name(file));
        nabedra_rt::task::spawn_on(&self.runtime, async move {
            let read = client.read(&bucket, &found.key, &found.etag, range).await;
            let read = read.map_err(|failure| match failure {
                // It was there when the query began.
                Failure::NotFound => refused(Failure::Changed, &name),
                other => refused(other, &name),
            });
            let _ = sender.send(read);
        });
        Box::new(move || {
            receiver
                .recv()
                .map_err(|_| unavailable("the server is ending"))?
        })
    }

    /// Whether a text file can be read in parts that don't depend on each other.
    pub fn divides(&self, file: usize) -> bool {
        let whole = WHOLE.lock().unwrap_or_else(PoisonError::into_inner);
        !whole.contains(&identity(&self.path.bucket, &self.files[file]))
    }

    /// From now on this server reads a file in one part.
    pub fn read_whole(&self, file: usize) {
        let mut whole = WHOLE.lock().unwrap_or_else(PoisonError::into_inner);
        if whole.len() >= MOST_WHOLE {
            whole.pop_first();
        }
        whole.insert(identity(&self.path.bucket, &self.files[file]));
        self.divided.store(true, Ordering::Relaxed);
    }

    /// Whether the query failed only because a file was divided, so that it can run again. The rows that
    /// it counted don't count any more.
    pub fn again(&self) -> bool {
        let again = self.divided.swap(false, Ordering::Relaxed);
        if again {
            let mut skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
            *skipped = Skipped::default();
        }
        again
    }

    /// Says which file an error is about.
    pub fn told(&self, file: usize, error: ProtocolError) -> ProtocolError {
        match error.code {
            ErrorCode::ValidationError => ProtocolError {
                message: format!("{}: {}", self.name(file), error.message),
                ..error
            },
            _ => error,
        }
    }

    pub fn skip(&self, bad: Vec<Bad>) {
        let mut skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
        skipped.count += bad.len() as u64;
        let before = |one: &Bad| (one.file, one.part, one.line);
        skipped.first.extend(bad);
        skipped.first.sort_by_key(before);
        skipped.first.truncate(TOLD_ROWS);
    }

    /// A part of a file was read to its end.
    pub fn ended(&self, file: usize, part: usize, lines: u64) {
        let mut skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
        skipped.lines.insert((file, part), lines);
    }

    pub fn skipped(&self) -> u64 {
        let skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
        skipped.count
    }

    /// The rows that were left out and why, or nothing when there are none.
    pub fn skipped_text(&self) -> Option<String> {
        let skipped = self.skipped.lock().unwrap_or_else(PoisonError::into_inner);
        if skipped.count == 0 {
            return None;
        }
        let one = |bad: &Bad| {
            let before = (0..bad.part).map(|part| skipped.lines.get(&(bad.file, part)));
            let before: Option<u64> = before.sum();
            let place = match before {
                Some(before) => format!("{} {}", self.unit(), before + bad.line),
                None => format!("part {}", bad.part + 1),
            };
            format!("{}, {place}: {}", self.name(bad.file), bad.problem)
        };
        let places: Vec<_> = skipped.first.iter().map(one).collect();
        let more = match skipped.count - places.len() as u64 {
            0 => "",
            _ => "; and more",
        };
        let rows = if skipped.count == 1 { "row" } else { "rows" };
        Some(format!(
            "{} bad {rows} left out: {}{more}",
            skipped.count,
            places.join("; ")
        ))
    }

    pub fn unit(&self) -> &'static str {
        match self.spec.format {
            FileFormat::Parquet => "row",
            _ => "line",
        }
    }
}

/// What identifies a file and its contents.
fn identity(bucket: &str, file: &Found) -> [u8; 16] {
    let mut digest = Sha256::new();
    for part in [bucket, &file.key, &file.etag] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    digest.update(file.size.to_le_bytes());
    let digest: [u8; 32] = digest.finalize().into();
    let mut id = [0; 16];
    id.copy_from_slice(&digest[..16]);
    id
}

/// The file of a path, those in the folder of a path, or those that a pattern means, in the order of
/// their names.
async fn list(
    client: &outside::Outside,
    path: &Path,
    shown: &str,
) -> Result<Vec<Found>, ProtocolError> {
    let failed = |failure| match failure {
        Failure::NotFound => refused(failure, &format!("the bucket {}", path.bucket)),
        other => refused(other, shown),
    };
    let (pattern, prefix) = if path.is_pattern() {
        (Some(Pattern::parse(&path.key)?), path.fixed().to_owned())
    } else {
        let one = client.list(&path.bucket, &path.key, 1, None).await;
        let (one, _) = one.map_err(failed)?;
        if let Some(file) = one.first()
            && file.key == path.key
            && !path.key.is_empty()
            && !path.key.ends_with('/')
        {
            return Ok(one);
        }
        let folder = path.key.trim_end_matches('/');
        let prefix = match folder {
            "" => String::new(),
            folder => format!("{folder}/"),
        };
        (None, prefix)
    };
    let mut files = Vec::new();
    let mut after = None;
    loop {
        let page = client.list(&path.bucket, &prefix, 1000, after).await;
        let (page, next) = page.map_err(failed)?;
        files.extend(page.into_iter().filter(|file| {
            !file.key.ends_with('/')
                && match &pattern {
                    Some(pattern) => pattern.matches(&file.key),
                    None => !has_hidden(&file.key[prefix.len()..]),
                }
        }));
        if files.len() > MOST_FILES {
            return Err(invalid(format!(
                "\"{shown}\" means more than {MOST_FILES} files. Read them in several queries"
            )));
        }
        if next.is_none() {
            break;
        }
        after = next;
    }
    if files.is_empty() {
        return Err(ProtocolError::new(
            ErrorCode::NotFound,
            format!("no file is \"{shown}\" or lies in it"),
            Outcome::NotApplied,
        ));
    }
    Ok(files)
}
