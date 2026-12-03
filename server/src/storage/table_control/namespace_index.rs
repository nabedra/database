//! Ordered, immutable name pages. A branch describes disjoint child ranges,
//! and every traversed child proves its advertised range and content digest.
use super::{NamespaceBinding, NamespaceBindingPage};
use crate::{
    protocol::validate_identifier,
    storage::{
        HistoryBudget, ObjectHash, ObjectKey, ObjectStore, Storage, StorageError,
        decision_index::Reads, listing::validate_limit,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::VecDeque, sync::Mutex};
use uuid::Uuid;

const PAGE_MAGIC: &[u8; 4] = b"NBNP";
const PAGE_FORMAT: u8 = 1;
const HEADER_BYTES: usize = 8;
#[cfg(not(test))]
const MAX_PAGE_BYTES: usize = 16 * 1024;
#[cfg(test)]
const MAX_PAGE_BYTES: usize = 1024;

/// Generation and deployment from the same namespace CAS input.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct NameStage {
    pub(super) deployment: Uuid,
    pub(super) generation: Uuid,
}

const STAGE_WITNESSES: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq)]
struct StageWitness {
    stage: NameStage,
    hash: ObjectHash,
}

/// A little over one KiB per storage handle with DDL. Each handle is scoped
/// to one object prefix. No downloaded page bytes or mutable heads live here.
#[derive(Default)]
pub(in crate::storage) struct NameStageWitnesses(Mutex<VecDeque<StageWitness>>);

impl NameStageWitnesses {
    fn contains(&self, witness: StageWitness) -> bool {
        self.0.lock().unwrap().contains(&witness)
    }

    fn remember(&self, witness: StageWitness) {
        let mut entries = self.0.lock().unwrap();
        if let Some(position) = entries.iter().position(|entry| *entry == witness) {
            entries.remove(position);
        } else if entries.len() == STAGE_WITNESSES {
            entries.pop_back();
        }
        entries.push_front(witness);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NamePageRef {
    pub(super) generation: Uuid,
    pub(super) first: String,
    last: String,
    pub(super) hash: ObjectHash,
}

impl NamePageRef {
    pub(super) fn covers(&self, name: &str) -> bool {
        self.first.as_str() <= name && name <= self.last.as_str()
    }

    pub(super) fn validate(&self) -> Result<(), StorageError> {
        if self.generation.is_nil()
            || self.first > self.last
            || validate_identifier(&self.first).is_err()
            || validate_identifier(&self.last).is_err()
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

enum NamePage {
    Leaf(Vec<(String, NamespaceBinding)>),
    Branch(Vec<NamePageRef>),
}

/// A decoded leaf and its immediate parent are enough for the common
/// edit. Deeper ancestors need only their immutable pointers.
pub(super) struct PreparedNameEdit {
    name: String,
    entries: Vec<(String, NamespaceBinding)>,
    slot: Result<usize, usize>,
    parent: Option<(NamePageRef, usize, Vec<NamePageRef>)>,
    ancestors: Vec<(NamePageRef, usize)>,
}

impl PreparedNameEdit {
    pub(super) fn binding(&self) -> Option<NamespaceBinding> {
        self.slot.ok().map(|index| self.entries[index].1)
    }
}

impl NamePage {
    fn bounds(&self) -> Option<(&str, &str)> {
        match self {
            Self::Leaf(entries) => Some((&entries.first()?.0, &entries.last()?.0)),
            Self::Branch(children) => Some((&children.first()?.first, &children.last()?.last)),
        }
    }

    fn decode(mut bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() > MAX_PAGE_BYTES || &take::<4>(&mut bytes)? != PAGE_MAGIC {
            return Err(StorageError::InvalidCatalog);
        }
        if take::<1>(&mut bytes)?[0] != PAGE_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        let kind = take::<1>(&mut bytes)?[0];
        let count = usize::from(u16::from_be_bytes(take(&mut bytes)?));
        let page = match kind {
            0 if count > 0 && count <= bytes.len() / 35 => {
                let mut entries = Vec::<(String, NamespaceBinding)>::with_capacity(count);
                for _ in 0..count {
                    let name = take_name(&mut bytes)?;
                    let table_id = Uuid::from_bytes(take(&mut bytes)?);
                    let request_id = Uuid::from_bytes(take(&mut bytes)?);
                    let flag = take::<1>(&mut bytes)?[0];
                    if flag > 1
                        || table_id.is_nil()
                        || request_id.is_nil()
                        || entries
                            .last()
                            .is_some_and(|(previous, _)| previous >= &name)
                    {
                        return Err(StorageError::InvalidCatalog);
                    }
                    entries.push((
                        name,
                        NamespaceBinding {
                            table_id,
                            request_id,
                            visible: flag == 1,
                        },
                    ));
                }
                Self::Leaf(entries)
            }
            1 if count >= 2 && count <= bytes.len() / 52 => {
                let mut children = Vec::<NamePageRef>::with_capacity(count);
                for _ in 0..count {
                    let child = NamePageRef {
                        first: take_name(&mut bytes)?,
                        last: take_name(&mut bytes)?,
                        generation: Uuid::from_bytes(take(&mut bytes)?),
                        hash: ObjectHash::from_bytes(take(&mut bytes)?),
                    };
                    child.validate()?;
                    if children
                        .last()
                        .is_some_and(|previous| previous.last >= child.first)
                    {
                        return Err(StorageError::InvalidCatalog);
                    }
                    children.push(child);
                }
                Self::Branch(children)
            }
            _ => return Err(StorageError::InvalidCatalog),
        };
        if !bytes.is_empty() {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(page)
    }
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], StorageError> {
    let (value, rest) = bytes
        .split_at_checked(N)
        .ok_or(StorageError::InvalidCatalog)?;
    *bytes = rest;
    value.try_into().map_err(|_| StorageError::InvalidCatalog)
}

fn take_name(bytes: &mut &[u8]) -> Result<String, StorageError> {
    let len = usize::from(take::<1>(bytes)?[0]);
    let (name, rest) = bytes
        .split_at_checked(len)
        .ok_or(StorageError::InvalidCatalog)?;
    let name = std::str::from_utf8(name).map_err(|_| StorageError::InvalidCatalog)?;
    validate_identifier(name).map_err(|_| StorageError::InvalidCatalog)?;
    *bytes = rest;
    Ok(name.to_owned())
}

fn encode_name(bytes: &mut Vec<u8>, name: &str) {
    // All callers hold validated identifiers of at most 64 bytes.
    bytes.push(name.len() as u8);
    bytes.extend_from_slice(name.as_bytes());
}

trait PageEntry {
    const KIND: u8;

    fn first(&self) -> &str;
    fn last(&self) -> &str;
    fn size(&self) -> usize;
    fn encode(&self, bytes: &mut Vec<u8>);
}

impl PageEntry for (String, NamespaceBinding) {
    const KIND: u8 = 0;

    fn first(&self) -> &str {
        &self.0
    }
    fn last(&self) -> &str {
        &self.0
    }
    fn size(&self) -> usize {
        34 + self.0.len()
    }

    fn encode(&self, bytes: &mut Vec<u8>) {
        encode_name(bytes, &self.0);
        bytes.extend(self.1.table_id.as_bytes());
        bytes.extend(self.1.request_id.as_bytes());
        bytes.push(u8::from(self.1.visible));
    }
}

impl PageEntry for NamePageRef {
    const KIND: u8 = 1;

    fn first(&self) -> &str {
        &self.first
    }
    fn last(&self) -> &str {
        &self.last
    }
    fn size(&self) -> usize {
        50 + self.first.len() + self.last.len()
    }

    fn encode(&self, bytes: &mut Vec<u8>) {
        encode_name(bytes, &self.first);
        encode_name(bytes, &self.last);
        bytes.extend(self.generation.as_bytes());
        bytes.extend(self.hash.as_bytes());
    }
}

impl<B: ObjectStore> Storage<B> {
    async fn read_name_page(
        &self,
        pointer: &NamePageRef,
        history: Option<(HistoryBudget, &mut Reads)>,
    ) -> Result<NamePage, StorageError> {
        let key = ObjectKey::namespace_name_page(pointer.generation, &pointer.first, &pointer.hash);
        let object = match history {
            Some((budget, reads)) => {
                self.read_table_history_object(&key, MAX_PAGE_BYTES, budget, reads)
                    .await?
            }
            None => self.read(&key, MAX_PAGE_BYTES).await?,
        };
        if ObjectHash::digest(&object.bytes) != pointer.hash {
            return Err(StorageError::InvalidCatalog);
        }
        let page = NamePage::decode(&object.bytes)?;
        if page.bounds() != Some((pointer.first.as_str(), pointer.last.as_str())) {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(page)
    }

    pub(super) async fn lookup_namespace_index(
        &self,
        root: Option<&NamePageRef>,
        name: &str,
        mut history: Option<(HistoryBudget, &mut Reads)>,
    ) -> Result<Option<NamespaceBinding>, StorageError> {
        let mut next = root.cloned();
        while let Some(pointer) = next {
            if !pointer.covers(name) {
                break;
            }
            let budget = history
                .as_mut()
                .map(|(budget, reads)| (*budget, &mut **reads));
            match self.read_name_page(&pointer, budget).await? {
                NamePage::Leaf(entries) => {
                    return Ok(entries
                        .binary_search_by(|(key, _)| key.as_str().cmp(name))
                        .ok()
                        .map(|index| entries[index].1));
                }
                NamePage::Branch(children) => {
                    next = children
                        .into_iter()
                        .find(|child| child.last.as_str() >= name);
                }
            }
        }
        Ok(None)
    }

    /// The last scanned binding is enough to resume. Keep one decoded page at
    /// a time, even when crossing many leaf or branch boundaries.
    pub(super) async fn scan_namespace_index(
        &self,
        root: Option<&NamePageRef>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<NamespaceBindingPage, StorageError> {
        validate_limit(limit)?;
        if let Some(after) = after {
            validate_identifier(after).map_err(|_| StorageError::InvalidPath)?;
        }
        let mut bindings = Vec::<(String, NamespaceBinding)>::with_capacity(limit);
        loop {
            let after = bindings.last().map(|(key, _)| key.as_str()).or(after);
            let mut next = root
                .cloned()
                .filter(|page| after.is_none_or(|key| page.last.as_str() > key));
            let mut found = false;
            while let Some(pointer) = next {
                match self.read_name_page(&pointer, None).await? {
                    NamePage::Branch(children) => {
                        next = children
                            .into_iter()
                            .find(|child| after.is_none_or(|key| child.last.as_str() > key));
                    }
                    NamePage::Leaf(entries) => {
                        let start = entries.partition_point(|(key, _)| {
                            after.is_some_and(|after| key.as_str() <= after)
                        });
                        if start == entries.len() {
                            return Err(StorageError::InvalidCatalog);
                        }
                        found = true;
                        for entry in entries.into_iter().skip(start) {
                            if bindings.len() == limit {
                                let next = bindings.last().map(|(key, _)| key.clone());
                                return Ok(NamespaceBindingPage { bindings, next });
                            }
                            bindings.push(entry);
                        }
                        break;
                    }
                }
            }
            if !found {
                return Ok(NamespaceBindingPage {
                    bindings,
                    next: None,
                });
            }
        }
    }

    pub(super) async fn prepare_namespace_edit(
        &self,
        root: Option<&NamePageRef>,
        name: &str,
    ) -> Result<PreparedNameEdit, StorageError> {
        validate_identifier(name).map_err(|_| StorageError::InvalidPath)?;
        let mut ancestors = Vec::new();
        let mut parent = None;
        let mut next = root.cloned();
        let entries = loop {
            let Some(pointer) = next else {
                break Vec::new();
            };
            match self.read_name_page(&pointer, None).await? {
                NamePage::Branch(children) => {
                    let index = children
                        .partition_point(|child| child.last.as_str() < name)
                        .min(children.len() - 1);
                    next = Some(children[index].clone());
                    if let Some((pointer, index, _)) = parent.replace((pointer, index, children)) {
                        ancestors.push((pointer, index));
                    }
                }
                NamePage::Leaf(entries) => break entries,
            }
        };
        let slot = entries.binary_search_by(|(key, _)| key.as_str().cmp(name));
        Ok(PreparedNameEdit {
            name: name.to_owned(),
            entries,
            slot,
            parent,
            ancestors,
        })
    }

    pub(super) async fn edit_namespace_index(
        &self,
        root: Option<&NamePageRef>,
        stage: NameStage,
        name: &str,
        value: Option<NamespaceBinding>,
    ) -> Result<Option<NamePageRef>, StorageError> {
        let mut edit = self.prepare_namespace_edit(root, name).await?;
        self.stage_namespace_edit(&mut edit, stage, value).await
    }

    pub(super) async fn stage_namespace_edit(
        &self,
        edit: &mut PreparedNameEdit,
        stage: NameStage,
        value: Option<NamespaceBinding>,
    ) -> Result<Option<NamePageRef>, StorageError> {
        match (edit.slot, value) {
            (Ok(index), Some(binding)) => edit.entries[index].1 = binding,
            (Ok(index), None) => {
                edit.entries.remove(index);
                edit.slot = Err(index);
            }
            (Err(index), Some(binding)) => {
                edit.entries.insert(index, (edit.name.clone(), binding));
                edit.slot = Ok(index);
            }
            (Err(_), None) => return Err(StorageError::InvalidCatalog),
        }
        let mut edited = self.stage_name_entries(stage, &edit.entries).await?;
        if let Some((_, index, children)) = &edit.parent {
            edited = self
                .stage_branch_edit(stage, children.clone(), *index, edited)
                .await?;
        }
        // Re-read deeper ancestors to keep decoded scratch bounded.
        for (pointer, index) in edit.ancestors.iter().rev() {
            let NamePage::Branch(children) = self.read_name_page(pointer, None).await? else {
                return Err(StorageError::InvalidCatalog);
            };
            edited = self
                .stage_branch_edit(stage, children, *index, edited)
                .await?;
        }
        if edited.len() > 1 {
            edited = self.stage_name_entries(stage, &edited).await?;
        }
        Ok(edited.pop())
    }

    async fn stage_branch_edit(
        &self,
        stage: NameStage,
        mut children: Vec<NamePageRef>,
        index: usize,
        edited: Vec<NamePageRef>,
    ) -> Result<Vec<NamePageRef>, StorageError> {
        children.splice(index..=index, edited);
        if children.len() <= 1 {
            Ok(children)
        } else {
            self.stage_name_entries(stage, &children).await
        }
    }

    async fn stage_name_entries<E: PageEntry + Sync>(
        &self,
        stage: NameStage,
        entries: &[E],
    ) -> Result<Vec<NamePageRef>, StorageError> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let size: usize = entries.iter().map(PageEntry::size).sum();
        if HEADER_BYTES + size <= MAX_PAGE_BYTES {
            return Ok(vec![self.stage_name_page(stage, entries, size).await?]);
        }
        let mut left_size = 0;
        let mut split = 0;
        for entry in entries {
            if left_size >= size / 2 {
                break;
            }
            left_size += entry.size();
            split += 1;
        }
        let (left, right) = entries.split_at(split);
        Ok(vec![
            self.stage_name_page(stage, left, left_size).await?,
            self.stage_name_page(stage, right, size - left_size).await?,
        ])
    }

    async fn stage_name_page<E: PageEntry + Sync>(
        &self,
        stage: NameStage,
        entries: &[E],
        size: usize,
    ) -> Result<NamePageRef, StorageError> {
        if HEADER_BYTES + size > MAX_PAGE_BYTES
            || entries.is_empty()
            || E::KIND == 1 && entries.len() < 2
        {
            return Err(StorageError::LimitExceeded);
        }
        let mut bytes = Vec::with_capacity(HEADER_BYTES + size);
        bytes.extend(PAGE_MAGIC);
        bytes.push(PAGE_FORMAT);
        bytes.push(E::KIND);
        bytes.extend((entries.len() as u16).to_be_bytes());
        for entry in entries {
            entry.encode(&mut bytes);
        }
        let first = entries[0].first().to_owned();
        let last = entries[entries.len() - 1].last().to_owned();
        let hash = ObjectHash::digest(&bytes);
        let key = ObjectKey::namespace_name_page(stage.generation, &first, &hash);
        let witness = StageWitness { stage, hash };
        // A witness only avoids an expected rejected PUT. Recheck exact
        // bytes, including when a previously seen key is now missing.
        let present = if self.name_stage_witnesses.contains(witness) {
            match self.read(&key, MAX_PAGE_BYTES).await {
                Ok(found) if found.bytes == bytes => true,
                Ok(_) => return Err(StorageError::Conflict),
                Err(StorageError::NotFound) => false,
                Err(error) => return Err(error),
            }
        } else {
            false
        };
        if !present {
            self.write_immutable(&key, bytes, MAX_PAGE_BYTES).await?;
        }
        // The namespace CAS still uses the input ETag. Once any collector
        // can delete this generation, that old ETag can no longer publish.
        self.name_stage_witnesses.remember(witness);
        Ok(NamePageRef {
            generation: stage.generation,
            first,
            last,
            hash,
        })
    }

    pub(super) async fn namespace_index_reaches(
        &self,
        root: Option<&NamePageRef>,
        generation: Uuid,
        first: &str,
        hash: ObjectHash,
    ) -> Result<bool, StorageError> {
        let mut next = root.cloned();
        while let Some(pointer) = next {
            if first < pointer.first.as_str() || first > pointer.last.as_str() {
                return Ok(false);
            }
            if pointer.generation == generation && pointer.hash == hash && pointer.first == first {
                return Ok(true);
            }
            match self.read_name_page(&pointer, None).await? {
                NamePage::Branch(children) => {
                    next = children
                        .into_iter()
                        .find(|child| child.last.as_str() >= first);
                }
                NamePage::Leaf(_) => break,
            }
        }
        Ok(false)
    }
}
