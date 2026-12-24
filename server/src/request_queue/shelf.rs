//! The accepted work that this machine keeps for the cluster, on its own disk.
//!
//! [`Shelf::keep`] returns once the work would survive a loss of power. The disk has a journal of
//! segments, which only grow: an entry says that some work is kept, or that it no longer is. Work that
//! arrives while the disk is busy goes to it together. After a start the journal is read once, and what
//! was cut off in the middle of a write counts for nothing. The memory has only the place of each work.
use super::{RequestKey, text};
use crate::storage::{CatalogFence, context::RequestContext};
use nabedra_rt::fs::{Fs, FsFile, FsLock, OpenMode};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::Bound,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use uuid::Uuid;

/// A request that was accepted, or is about to be, without anything about how it goes on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Work {
    pub key: RequestKey,
    pub digest: String,
    pub context: Option<RequestContext>,
    #[serde(with = "text")]
    pub body: Vec<u8>,
}

/// Names work without its content.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Named {
    pub key: RequestKey,
    pub digest: String,
}

impl Work {
    pub fn named(&self) -> Named {
        Named {
            key: self.key.clone(),
            digest: self.digest.clone(),
        }
    }
}

/// Why this machine doesn't keep some work. In every case but `Broken` it has no copy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoRoom {
    Full,
    /// Somebody who leads no longer asks.
    Stale,
    /// Other work has the same identity.
    Conflict,
    /// The disk failed. What was asked for last may be there after a start.
    Broken,
}

const MAGIC: &[u8; 8] = b"NBWORK01";
/// A segment that has this much gets no more entries.
const SEGMENT: u64 = 4 << 20;
/// Bytes of entries that nobody needs, before old segments are written again without them.
const SLACK: u64 = 32 << 20;
/// Length and checksum of an entry, and the checksum of these two.
const HEAD: usize = 12;
const KEEP: u8 = 1;
const LET_GO: u8 = 2;
/// What a page of names has at most.
pub(crate) const PAGE: usize = 1000;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Label {
    named: Named,
    /// The context has credentials of the owner of the data, so the disk gets it encrypted.
    context: Option<Vec<u8>>,
}

#[derive(Clone)]
struct Place {
    digest: String,
    segment: u64,
    /// The entry without its head.
    at: u64,
    len: u32,
}

#[derive(Default)]
struct State {
    works: BTreeMap<RequestKey, Place>,
    /// Bytes of the entries in `works` and of those on their way.
    bytes: u64,
    /// The leader that this machine last heard, and the runs before it.
    heard: Option<CatalogFence>,
    past: BTreeSet<Uuid>,
    /// Entries for the next write.
    waiting: Vec<Entry>,
    coming: BTreeMap<RequestKey, (String, u64)>,
    queued: u64,
    flushed: u64,
    /// A full disk stopped this batch. Flush it before taking more entries.
    stalled: Option<u64>,
    broken: bool,
}

struct Entry {
    bytes: Vec<u8>,
    what: What,
}
enum What {
    Keep(Named),
    LetGo(Vec<Named>),
}

struct Segment {
    file: Arc<dyn FsFile>,
    len: u64,
}

struct Journal {
    segments: BTreeMap<u64, Segment>,
    /// The one that gets the entries. A start begins a new one with its first entry.
    current: Option<u64>,
    next: u64,
}

pub(crate) struct Shelf {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    limit: u64,
    seal: LessSafeKey,
    state: Mutex<State>,
    journal: Arc<tokio::sync::Mutex<Journal>>,
    _lock: FsLock,
}

impl Shelf {
    /// Reads what the journal in `dir` has. Nobody else may have it open.
    pub fn open(fs: Arc<dyn Fs>, dir: &Path, limit: u64, secret: &[u8]) -> io::Result<Arc<Self>> {
        fs.create_dir_all(dir)?;
        let lock = fs.lock(&dir.join("lock"))?;
        let key = Sha256::new()
            .chain_update(b"nabedra.work.v1\0")
            .chain_update(secret)
            .finalize();
        let seal = UnboundKey::new(&AES_256_GCM, &key).expect("a key of 32 bytes");
        let mut state = State::default();
        let mut numbers: Vec<u64> = (fs.list(dir)?.iter())
            .filter_map(|path| {
                path.file_name()?
                    .to_str()?
                    .strip_suffix(".work")?
                    .parse()
                    .ok()
            })
            .collect();
        numbers.sort_unstable();
        let mut journal = Journal {
            segments: BTreeMap::new(),
            current: None,
            next: numbers.last().map_or(1, |last| last + 1),
        };
        for number in numbers {
            let file = fs.open(&path(dir, number), OpenMode::Read)?;
            let len = read_segment(file.as_ref(), number, &mut state)?;
            journal.segments.insert(number, Segment { file, len });
        }
        state.bytes = state.works.values().map(|place| u64::from(place.len)).sum();
        let shelf = Self {
            fs,
            dir: dir.to_owned(),
            limit,
            seal: LessSafeKey::new(seal),
            state: Mutex::new(state),
            journal: Arc::new(tokio::sync::Mutex::new(journal)),
            _lock: lock,
        };
        {
            let mut journal = shelf.journal.try_lock().expect("nobody else has it");
            shelf.clean(&mut journal)?;
        }
        Ok(Arc::new(shelf))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the cluster has moved on from the leader that asks. A leader that is heard here makes
    /// every earlier one one of the past.
    fn hear(state: &mut State, fence: CatalogFence) -> bool {
        match state.heard {
            _ if state.past.contains(&fence.run_id) => return false,
            Some(heard) if heard.run_id == fence.run_id => {
                if fence.scheduler_term < heard.scheduler_term {
                    return false;
                }
            }
            Some(heard) => {
                state.past.insert(heard.run_id);
            }
            None => {}
        }
        state.heard = Some(fence);
        true
    }

    /// Returns once the work would survive a loss of power. Asking again costs nothing.
    pub async fn keep(self: &Arc<Self>, fence: CatalogFence, work: &Work) -> Result<(), NoRoom> {
        self.resume().await?;
        let named = work.named();
        let mut entry = None;
        let ticket = loop {
            {
                let mut state = self.state();
                let state = &mut *state;
                if state.broken {
                    return Err(NoRoom::Broken);
                }
                if !Self::hear(state, fence) {
                    return Err(NoRoom::Stale);
                }
                if let Some((digest, ticket)) = state.coming.get(&named.key) {
                    if *digest != named.digest {
                        return Err(NoRoom::Conflict);
                    }
                    break *ticket;
                }
                if let Some(place) = state.works.get(&named.key) {
                    return if place.digest == named.digest {
                        Ok(())
                    } else {
                        Err(NoRoom::Conflict)
                    };
                }
                if let Some(bytes) = entry.take() {
                    let bytes: Vec<u8> = bytes;
                    let len = (bytes.len() - HEAD) as u64;
                    if state.bytes + len > self.limit {
                        return Err(NoRoom::Full);
                    }
                    state.bytes += len;
                    state.queued += 1;
                    let ticket = state.queued;
                    let coming = (named.digest.clone(), ticket);
                    state.coming.insert(named.key.clone(), coming);
                    let what = What::Keep(named);
                    state.waiting.push(Entry { bytes, what });
                    break ticket;
                }
            }
            // Large work takes a moment, so nobody waits for the state meanwhile.
            entry = Some(self.entry(work).map_err(|_| NoRoom::Broken)?);
        };
        self.flush(ticket).await
    }

    fn entry(&self, work: &Work) -> io::Result<Vec<u8>> {
        let context = match &work.context {
            Some(context) => {
                let mut bytes = serde_json::to_vec(context).map_err(io::Error::other)?;
                let nonce: [u8; 12] = nabedra_rt::ids::uuid_v4().as_bytes()[..12]
                    .try_into()
                    .expect("12 bytes");
                self.seal
                    .seal_in_place_append_tag(
                        Nonce::assume_unique_for_key(nonce),
                        Aad::from(work.digest.as_bytes()),
                        &mut bytes,
                    )
                    .map_err(|_| io::Error::other("cannot encrypt"))?;
                bytes.extend_from_slice(&nonce);
                Some(bytes)
            }
            None => None,
        };
        let label = Label {
            named: work.named(),
            context,
        };
        let label = serde_json::to_vec(&label).map_err(io::Error::other)?;
        Ok(framed(KEEP, &label, &work.body))
    }

    /// Forgets work, and returns once a start would not find it either.
    pub async fn let_go(self: &Arc<Self>, which: &[Named]) -> Result<(), NoRoom> {
        self.resume().await?;
        let ticket = {
            let mut state = self.state();
            let state = &mut *state;
            if state.broken {
                return Err(NoRoom::Broken);
            }
            let known: Vec<Named> = (which.iter())
                .filter(|named| {
                    let is = |digest: &String| *digest == named.digest;
                    (state.works.get(&named.key)).is_some_and(|place| is(&place.digest))
                        || (state.coming.get(&named.key)).is_some_and(|(digest, _)| is(digest))
                })
                .cloned()
                .collect();
            if known.is_empty() {
                return Ok(());
            }
            let names = serde_json::to_vec(&known).map_err(|_| NoRoom::Broken)?;
            state.queued += 1;
            state.waiting.push(Entry {
                bytes: framed(LET_GO, &names, &[]),
                what: What::LetGo(known),
            });
            state.queued
        };
        self.flush(ticket).await
    }

    async fn resume(self: &Arc<Self>) -> Result<(), NoRoom> {
        let stalled = self.state().stalled;
        if let Some(ticket) = stalled {
            self.flush(ticket).await?;
        }
        Ok(())
    }

    /// Writes what waits, unless somebody else did it meanwhile.
    async fn flush(self: &Arc<Self>, ticket: u64) -> Result<(), NoRoom> {
        let journal = self.journal.clone().lock_owned().await;
        {
            let state = self.state();
            if state.flushed >= ticket {
                return Ok(());
            }
            if state.broken {
                return Err(NoRoom::Broken);
            }
        }
        // It goes on when the caller gives up, and nobody else writes before it is over.
        let shelf = self.clone();
        nabedra_rt::task::spawn_blocking(move || {
            let mut journal = journal;
            shelf.write(&mut journal)
        })
        .await
        .map_err(|_| NoRoom::Broken)?
        .map_err(|error| {
            if is_full(&error) {
                tracing::error!("the disk for accepted work is full, so this machine keeps no more");
            } else {
                tracing::error!(%error, "the disk for accepted work failed, so this machine keeps none");
            }
            NoRoom::Broken
        })
    }

    fn write(&self, journal: &mut Journal) -> io::Result<()> {
        let (mut entries, ticket) = {
            let mut state = self.state();
            (std::mem::take(&mut state.waiting), state.queued)
        };
        let mut done = self.append(journal, &entries);
        if done.as_ref().is_err_and(is_full) {
            let bytes = entries
                .iter()
                .map(|entry| entry.bytes.len() as u64)
                .sum::<u64>();
            crate::storage::disk_cache::make_free(&self.dir, bytes + 2 * SEGMENT);
            done = self.append(journal, &entries);
        }
        let mut state = self.state();
        let state = &mut *state;
        let (number, places) = match done {
            Ok(done) => done,
            Err(error) => {
                if is_full(&error) {
                    // A later flush acknowledges every earlier ticket too. Keep this batch
                    // in order, including removals, until its sync succeeds.
                    entries.append(&mut state.waiting);
                    state.waiting = entries;
                    state.stalled = Some(ticket);
                } else {
                    state.broken = true;
                }
                return Err(error);
            }
        };
        for (entry, at) in entries.into_iter().zip(places) {
            match entry.what {
                What::Keep(named) => {
                    state.coming.remove(&named.key);
                    let place = Place {
                        digest: named.digest,
                        segment: number,
                        at: at + HEAD as u64,
                        len: (entry.bytes.len() - HEAD) as u32,
                    };
                    state.works.insert(named.key, place);
                }
                What::LetGo(which) => {
                    for named in which {
                        let gone = state.works.get(&named.key);
                        if gone.is_some_and(|place| place.digest == named.digest) {
                            let place = state.works.remove(&named.key).expect("just seen");
                            state.bytes -= u64::from(place.len);
                        }
                    }
                }
            }
        }
        state.stalled = None;
        state.flushed = ticket;
        Ok(())
    }

    /// Puts entries behind each other in one segment, and returns its number and their places.
    fn append(&self, journal: &mut Journal, entries: &[Entry]) -> io::Result<(u64, Vec<u64>)> {
        let full = |journal: &Journal| {
            (journal.current).is_none_or(|current| journal.segments[&current].len >= SEGMENT)
        };
        if full(journal) {
            self.begin(journal)?;
            self.clean(journal)?;
        }
        let number = journal.current.expect("a segment that takes entries");
        let segment = journal.segments.get_mut(&number).expect("the current one");
        let mut at = segment.len;
        let total: usize = entries.iter().map(|entry| entry.bytes.len()).sum();
        let mut together = Vec::with_capacity(total);
        let mut places = Vec::with_capacity(entries.len());
        for entry in entries {
            places.push(at);
            at += entry.bytes.len() as u64;
            together.extend_from_slice(&entry.bytes);
        }
        segment.file.write_all_at(&together, segment.len)?;
        segment.file.sync_data()?;
        segment.len = at;
        Ok((number, places))
    }

    fn begin(&self, journal: &mut Journal) -> io::Result<()> {
        let number = journal.next;
        journal.next += 1;
        let file = self
            .fs
            .open(&path(&self.dir, number), OpenMode::CreateNew)?;
        // Then most writes change no size. A disk that can't do it is only slower.
        let _ = file.preallocate(SEGMENT);
        let begun = (file.write_all_at(MAGIC, 0))
            .and_then(|()| file.sync_all())
            .and_then(|()| self.fs.sync_dir(&self.dir));
        if let Err(error) = begun {
            let _ = self.fs.remove(&path(&self.dir, number));
            return Err(error);
        }
        let len = MAGIC.len() as u64;
        journal.segments.insert(number, Segment { file, len });
        journal.current = Some(number);
        Ok(())
    }

    /// Removes the oldest segments when nothing in them is needed. Later ones wait for them, because
    /// they may say that something in an older one no longer is.
    fn clean(&self, journal: &mut Journal) -> io::Result<()> {
        loop {
            let Some((&oldest, segment)) = journal.segments.first_key_value() else {
                return Ok(());
            };
            if Some(oldest) == journal.current {
                return Ok(());
            }
            let (needed, live) = {
                let state = self.state();
                let needed: Vec<_> = (state.works.iter())
                    .filter(|(_, place)| place.segment == oldest)
                    .map(|(key, place)| (key.clone(), place.clone()))
                    .collect();
                (needed, state.bytes)
            };
            if !needed.is_empty() {
                let all: u64 = journal.segments.values().map(|one| one.len).sum();
                if all < SLACK + 2 * live || journal.current.is_none() {
                    return Ok(());
                }
                let file = segment.file.clone();
                for (key, place) in needed {
                    self.move_on(journal, file.as_ref(), key, place)?;
                }
                continue;
            }
            journal.segments.remove(&oldest);
            self.fs.remove(&path(&self.dir, oldest))?;
        }
    }

    fn move_on(
        &self,
        journal: &mut Journal,
        file: &dyn FsFile,
        key: RequestKey,
        place: Place,
    ) -> io::Result<()> {
        let mut bytes = vec![0; HEAD + place.len as usize];
        file.read_exact_at(&mut bytes, place.at - HEAD as u64)?;
        let number = journal.current.expect("checked by the caller");
        let segment = journal.segments.get_mut(&number).expect("the current one");
        segment.file.write_all_at(&bytes, segment.len)?;
        segment.file.sync_data()?;
        let at = segment.len + HEAD as u64;
        segment.len += bytes.len() as u64;
        let mut state = self.state();
        if let Some(moved) = state.works.get_mut(&key) {
            moved.segment = number;
            moved.at = at;
        }
        Ok(())
    }

    /// The names of what is kept, page by page. From here on nobody who led before can add to it.
    pub async fn kept(
        self: &Arc<Self>,
        fence: CatalogFence,
        after: Option<&RequestKey>,
    ) -> Result<(Vec<Named>, bool), NoRoom> {
        let ticket = {
            let mut state = self.state();
            if !Self::hear(&mut state, fence) {
                return Err(NoRoom::Stale);
            }
            state.queued
        };
        // What an earlier leader asked for a moment ago is either on the disk now or never will be.
        self.flush(ticket).await?;
        let state = self.state();
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut names = state
            .works
            .range::<RequestKey, _>((from, Bound::Unbounded))
            .map(|(key, place)| Named {
                key: key.clone(),
                digest: place.digest.clone(),
            });
        let page: Vec<_> = names.by_ref().take(PAGE).collect();
        Ok((page, names.next().is_none()))
    }

    /// Reads work from the disk. Nothing when it isn't kept or is damaged.
    pub async fn take(self: &Arc<Self>, named: &Named) -> Option<Work> {
        let (file, place) = {
            let journal = self.journal.lock().await;
            let place = self.state().works.get(&named.key)?.clone();
            let file = journal.segments.get(&place.segment)?.file.clone();
            (file, place)
        };
        if place.digest != named.digest {
            return None;
        }
        let shelf = self.clone();
        let named = named.clone();
        nabedra_rt::task::spawn_blocking(move || {
            let mut bytes = vec![0; HEAD + place.len as usize];
            file.read_exact_at(&mut bytes, place.at - HEAD as u64)
                .ok()?;
            let (kind, label, body) = opened(&bytes)?;
            let label: Label = serde_json::from_slice(label).ok()?;
            if kind != KEEP || label.named != named {
                return None;
            }
            let context = match label.context {
                Some(sealed) => Some(shelf.unseal(sealed, &named.digest)?),
                None => None,
            };
            Some(Work {
                key: named.key,
                digest: named.digest,
                context,
                body: body.to_vec(),
            })
        })
        .await
        .ok()?
    }

    fn unseal(&self, mut sealed: Vec<u8>, digest: &str) -> Option<RequestContext> {
        let nonce: [u8; 12] = sealed
            .split_off(sealed.len().checked_sub(12)?)
            .try_into()
            .ok()?;
        let bytes = self
            .seal
            .open_in_place(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(digest.as_bytes()),
                &mut sealed,
            )
            .ok()?;
        serde_json::from_slice(bytes).ok()
    }
}

fn is_full(error: &io::Error) -> bool {
    use io::ErrorKind::{QuotaExceeded, StorageFull};
    matches!(error.kind(), StorageFull | QuotaExceeded)
}

fn path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:016}.work"))
}

fn framed(kind: u8, label: &[u8], body: &[u8]) -> Vec<u8> {
    let len = 5 + label.len() + body.len();
    let mut bytes = Vec::with_capacity(HEAD + len);
    bytes.extend_from_slice(&[0; HEAD]);
    bytes.push(kind);
    bytes.extend_from_slice(&(label.len() as u32).to_le_bytes());
    bytes.extend_from_slice(label);
    bytes.extend_from_slice(body);
    let sum = crc32fast::hash(&bytes[HEAD..]);
    bytes[..4].copy_from_slice(&(len as u32).to_le_bytes());
    bytes[4..8].copy_from_slice(&sum.to_le_bytes());
    let head = crc32fast::hash(&bytes[..8]);
    bytes[8..HEAD].copy_from_slice(&head.to_le_bytes());
    bytes
}

/// The length of an entry and its checksum, if this is the head of one.
fn head(bytes: &[u8]) -> Option<(usize, u32)> {
    let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
    (bytes.len() >= HEAD && word(0) >= 5 && word(8) == crc32fast::hash(&bytes[..8]))
        .then(|| (word(0) as usize, word(4)))
}

/// The kind, the label and the body of an entry that is whole.
fn opened(bytes: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (len, sum) = head(bytes)?;
    let entry = bytes.get(HEAD..HEAD + len)?;
    if crc32fast::hash(entry) != sum {
        return None;
    }
    let label = u32::from_le_bytes(entry[1..5].try_into().expect("4 bytes")) as usize;
    let rest = &entry[5..];
    (label <= rest.len()).then(|| (entry[0], &rest[..label], &rest[label..]))
}

/// Applies the entries of a segment up to the first that isn't there, and returns where that is. An
/// entry whose content is damaged is left out.
fn read_segment(file: &dyn FsFile, number: u64, state: &mut State) -> io::Result<u64> {
    let len = file.len()?;
    let mut at = MAGIC.len() as u64;
    let mut magic = [0; 8];
    if len < at {
        return Ok(len);
    }
    file.read_exact_at(&mut magic, 0)?;
    if &magic != MAGIC {
        // A start that was cut off left it empty.
        if magic == [0; 8] {
            return Ok(at);
        }
        return Err(io::Error::other(
            "the directory of accepted work has a file of another version",
        ));
    }
    while at + HEAD as u64 <= len {
        let mut bytes = vec![0; HEAD];
        file.read_exact_at(&mut bytes, at)?;
        let Some((size, _)) = head(&bytes) else {
            break;
        };
        let end = at + (HEAD + size) as u64;
        if end > len {
            break;
        }
        bytes.resize(HEAD + size, 0);
        file.read_exact_at(&mut bytes[HEAD..], at + HEAD as u64)?;
        match opened(&bytes) {
            Some((KEEP, label, _)) => {
                let label: Label = serde_json::from_slice(label).map_err(io::Error::other)?;
                let place = Place {
                    digest: label.named.digest,
                    segment: number,
                    at: at + HEAD as u64,
                    len: size as u32,
                };
                state.works.insert(label.named.key, place);
            }
            Some((LET_GO, names, _)) => {
                let names: Vec<Named> = serde_json::from_slice(names).map_err(io::Error::other)?;
                for named in names {
                    state.works.remove(&named.key);
                }
            }
            _ => tracing::warn!(segment = number, at, "damaged accepted work was left out"),
        }
        at = end;
    }
    Ok(at)
}
