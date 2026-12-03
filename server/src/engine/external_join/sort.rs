use super::{
    allocate,
    codec::{Cell, HEADER, Record},
    corrupt, limit, scratch,
};
use crate::{
    engine::equijoin::JoinError,
    node::spool::{SpoolOperation, SpoolPayload, SpoolReader, SpoolWriter},
    protocol::Row,
};
use sha2::{Digest, Sha256};
use std::{
    io::{BufReader, Read, Seek, SeekFrom},
    mem::size_of,
    sync::Arc,
};

const FAN_IN: usize = 8;
const IO_BYTES: usize = 8 * 1024;
const BOOKKEEPING: usize = 16 * 1024;
const LENGTH_BYTES: usize = size_of::<u32>();
const CHECKSUM_BYTES: usize = 32;
const PREFIX: usize = LENGTH_BYTES + CHECKSUM_BYTES;

#[derive(Clone, Copy)]
pub(crate) struct SortLimits {
    pub(super) workspace_bytes: usize,
    arena: usize,
    positions: usize,
    pub(super) max_record_bytes: usize,
}

impl SortLimits {
    /// Partition a caller-held workspace between a chunk, its index, the
    /// bounded merge frontier and the small, logarithmic tier directory.
    pub(crate) fn new(workspace_bytes: usize, max_record_bytes: usize) -> Result<Self, JoinError> {
        if !(HEADER + 1..=u32::MAX as usize).contains(&max_record_bytes) {
            return Err(limit("invalid local join record budget"));
        }
        let merge_bytes = max_record_bytes
            .checked_add(IO_BYTES)
            .and_then(|bytes| bytes.checked_mul(FAN_IN))
            .and_then(|bytes| bytes.checked_add(IO_BYTES + BOOKKEEPING))
            .ok_or_else(|| limit("local join workspace is too small"))?;
        let sort_bytes = workspace_bytes
            .checked_sub(merge_bytes)
            .filter(|bytes| *bytes >= max_record_bytes + 2 * size_of::<Position>())
            .ok_or_else(|| limit("local join workspace is too small"))?;
        let positions = sort_bytes / (2 * size_of::<Position>());
        let arena = sort_bytes - positions * size_of::<Position>();
        if arena < max_record_bytes {
            return Err(limit(
                "local join workspace cannot hold one maximum-size record",
            ));
        }
        Ok(Self {
            workspace_bytes,
            arena,
            positions,
            max_record_bytes,
        })
    }

    pub(super) fn reader_bytes(self, readers: usize) -> Result<usize, JoinError> {
        self.max_record_bytes
            .checked_add(IO_BYTES)
            .and_then(|bytes| bytes.checked_mul(readers))
            .and_then(|bytes| bytes.checked_add(BOOKKEEPING))
            .ok_or_else(|| limit("local join readers exceed workspace"))
    }
}

struct Position {
    begin: usize,
    end: usize,
}

/// One private operation may create both builders; seal and drop one builder
/// before opening the next unless both workspaces are independently charged.
pub(crate) struct RunBuilder {
    spool: Arc<SpoolOperation>,
    limits: SortLimits,
    data: Vec<u8>,
    positions: Vec<Position>,
    tiers: Vec<Vec<SpoolPayload>>,
    ordinal: u64,
    failed: bool,
}

impl RunBuilder {
    pub(crate) fn new(spool: Arc<SpoolOperation>, limits: SortLimits) -> Result<Self, JoinError> {
        Ok(Self {
            spool,
            limits,
            data: allocate(limits.arena)?,
            positions: allocate(limits.positions)?,
            tiers: allocate(64)?,
            ordinal: 0,
            failed: false,
        })
    }

    pub(crate) fn push_row(
        &mut self,
        row: &Row,
        key: &str,
        columns: &[&str],
    ) -> Result<(), JoinError> {
        let key = Cell::from_scalar(row.get(key)).inspect_err(|_| self.failed = true)?;
        match key {
            Cell::Null => return Ok(()),
            Cell::Float(_) => {
                self.failed = true;
                return Err(corrupt());
            }
            _ => {}
        }
        self.push(
            &[key],
            columns
                .iter()
                .map(|column| Cell::from_scalar(row.get(*column))),
        )
    }

    pub(super) fn push<'b>(
        &mut self,
        keys: &[Cell<'b>],
        values: impl Iterator<Item = Result<Cell<'b>, JoinError>> + Clone,
    ) -> Result<(), JoinError> {
        if self.failed {
            return Err(corrupt());
        }
        self.push_record(keys, values)
            .inspect_err(|_| self.failed = true)
    }

    fn push_record<'b>(
        &mut self,
        keys: &[Cell<'b>],
        values: impl Iterator<Item = Result<Cell<'b>, JoinError>> + Clone,
    ) -> Result<(), JoinError> {
        if !(1..=4).contains(&keys.len()) {
            return Err(corrupt());
        }
        let mut bytes = HEADER;
        let mut fields = 0u16;
        let too_wide = || limit("local join record exceeds its byte budget");
        for key in keys {
            bytes = bytes.checked_add(key.byte_len()?).ok_or_else(too_wide)?;
        }
        for value in values.clone() {
            let value = value?;
            fields = fields.checked_add(1).ok_or_else(too_wide)?;
            bytes = bytes.checked_add(value.byte_len()?).ok_or_else(too_wide)?;
        }
        if bytes > self.limits.max_record_bytes {
            return Err(too_wide());
        }
        if self.positions.len() == self.limits.positions
            || bytes > self.limits.arena - self.data.len()
        {
            self.flush()?;
        }
        let begin = self.data.len();
        self.data.extend_from_slice(&self.ordinal.to_le_bytes());
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .ok_or_else(|| limit("local join run offset overflow"))?;
        self.data.push(keys.len() as u8);
        self.data.extend_from_slice(&fields.to_le_bytes());
        for value in keys.iter().copied() {
            value.put(&mut self.data);
        }
        for value in values {
            value?.put(&mut self.data);
        }
        self.positions.push(Position {
            begin,
            end: self.data.len(),
        });
        Ok(())
    }

    fn flush(&mut self) -> Result<(), JoinError> {
        if self.positions.is_empty() {
            return Ok(());
        }
        let data = &self.data;
        self.positions.sort_unstable_by(|a, b| {
            let a = Record::parse(&data[a.begin..a.end]).expect("locally encoded record");
            let b = Record::parse(&data[b.begin..b.end]).expect("locally encoded record");
            a.compare(b)
        });
        let mut output = RunWriter::new(&self.spool)?;
        for position in &self.positions {
            output.write(&data[position.begin..position.end])?;
        }
        let mut run = output.finish()?;
        self.data.clear();
        self.positions.clear();
        // Resolve full tiers online. At most seven immutably sealed runs
        // remain at a tier, regardless of the total physical row count.
        for level in 0..64 {
            if level == self.tiers.len() {
                self.tiers.push(allocate(FAN_IN)?);
            }
            let tier = &mut self.tiers[level];
            tier.push(run);
            if tier.len() < FAN_IN {
                return Ok(());
            }
            run = merge(&self.spool, tier, self.limits)?;
            tier.clear();
        }
        Err(limit("local join run offset overflow"))
    }

    pub(crate) fn finish(mut self) -> Result<SortedRun, JoinError> {
        if self.failed {
            return Err(corrupt());
        }
        self.flush()?;
        drop(self.data);
        drop(self.positions);
        let mut pending = None;
        for mut tier in self.tiers {
            if let Some(run) = pending.take() {
                tier.push(run);
            }
            pending = match tier.len() {
                0 => None,
                1 => tier.pop(),
                _ => Some(merge(&self.spool, &tier, self.limits)?),
            };
        }
        Ok(SortedRun {
            payload: pending,
            limits: self.limits,
        })
    }
}

pub(crate) struct SortedRun {
    payload: Option<SpoolPayload>,
    pub(super) limits: SortLimits,
}

impl SortedRun {
    pub(super) fn reader(&self) -> Result<RunReader, JoinError> {
        RunReader::new(self.payload.as_ref(), self.limits.max_record_bytes)
    }
}

pub(super) struct RunReader {
    input: Option<BufReader<SpoolReader>>,
    position: Option<u64>,
    next: u64,
    end: u64,
    max_bytes: usize,
    data: Vec<u8>,
}

impl RunReader {
    fn new(payload: Option<&SpoolPayload>, max_bytes: usize) -> Result<Self, JoinError> {
        let input = payload
            .map(SpoolPayload::open)
            .transpose()
            .map_err(scratch)?
            .map(|file| BufReader::with_capacity(IO_BYTES, file));
        Ok(Self {
            input,
            position: None,
            next: 0,
            end: payload.map_or(0, SpoolPayload::len),
            max_bytes,
            data: allocate(max_bytes)?,
        })
    }

    pub(super) fn read_at(&mut self, position: u64) -> Result<bool, JoinError> {
        if self.position == Some(position) {
            return Ok(true);
        }
        self.position = None;
        if position == self.end {
            return Ok(false);
        }
        let input = self.input.as_mut().ok_or_else(corrupt)?;
        if position != self.next {
            input
                .seek(SeekFrom::Start(position))
                .map_err(|_| corrupt())?;
        }
        let mut prefix = [0; PREFIX];
        input.read_exact(&mut prefix).map_err(|_| corrupt())?;
        let length = u32::from_le_bytes(prefix[..LENGTH_BYTES].try_into().unwrap()) as usize;
        let next = position
            .checked_add(PREFIX as u64)
            .and_then(|p| p.checked_add(length as u64))
            .filter(|p| *p <= self.end)
            .ok_or_else(corrupt)?;
        if !(HEADER..=self.max_bytes).contains(&length) {
            return Err(corrupt());
        }
        self.data.resize(length, 0);
        input.read_exact(&mut self.data).map_err(|_| corrupt())?;
        let checksum: [u8; CHECKSUM_BYTES] = Sha256::digest(&self.data).into();
        if checksum != prefix[LENGTH_BYTES..] {
            return Err(corrupt());
        }
        Record::parse(&self.data)?;
        self.position = Some(position);
        self.next = next;
        Ok(true)
    }

    pub(super) fn next(&self) -> u64 {
        self.next
    }

    pub(super) fn record(&self) -> Record<'_> {
        assert!(self.position.is_some(), "a loaded run record is required");
        Record::parse(&self.data).expect("run frame validated at load")
    }
}

struct RunWriter {
    writer: SpoolWriter,
    buffer: Vec<u8>,
}

impl RunWriter {
    fn new(spool: &SpoolOperation) -> Result<Self, JoinError> {
        let buffer = allocate(IO_BYTES)?;
        // The operation and shared process quotas still fence each append.
        let writer = spool.writer(u64::MAX).map_err(scratch)?;
        Ok(Self { writer, buffer })
    }

    fn append(&mut self, bytes: &[u8]) -> Result<(), JoinError> {
        if bytes.len() > IO_BYTES - self.buffer.len() {
            self.flush()?;
        }
        if bytes.len() > IO_BYTES {
            return self.writer.append(bytes).map_err(scratch);
        }
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn write(&mut self, frame: &[u8]) -> Result<(), JoinError> {
        let mut prefix = [0; PREFIX];
        prefix[..LENGTH_BYTES].copy_from_slice(&(frame.len() as u32).to_le_bytes());
        prefix[LENGTH_BYTES..].copy_from_slice(&Sha256::digest(frame));
        self.append(&prefix)?;
        self.append(frame)
    }

    fn flush(&mut self) -> Result<(), JoinError> {
        if !self.buffer.is_empty() {
            self.writer.append(&self.buffer).map_err(scratch)?;
            self.buffer.clear();
        }
        Ok(())
    }

    fn finish(mut self) -> Result<SpoolPayload, JoinError> {
        self.flush()?;
        self.writer.finish().map_err(scratch)
    }
}

fn merge(
    spool: &SpoolOperation,
    runs: &[SpoolPayload],
    limits: SortLimits,
) -> Result<SpoolPayload, JoinError> {
    let mut readers = allocate(runs.len())?;
    for run in runs {
        let mut reader = RunReader::new(Some(run), limits.max_record_bytes)?;
        reader.read_at(0)?;
        readers.push(reader);
    }
    let mut output = RunWriter::new(spool)?;
    // At most eight candidates per comparison pass. No merge heap borrows
    // mutable reader storage and no row or key is copied into a queue.
    while let Some((index, _)) = readers
        .iter()
        .enumerate()
        .filter(|(_, reader)| reader.position.is_some())
        .min_by(|(_, a), (_, b)| a.record().compare(b.record()))
    {
        let reader = &mut readers[index];
        output.write(&reader.data)?;
        reader.read_at(reader.next())?;
    }
    output.finish()
}
