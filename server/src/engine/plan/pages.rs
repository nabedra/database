//! A result in parts, each as it is sent.
//!
//! A [`Place`] says where the next part starts. It is small and other workers keep a copy, so a client
//! can go on after its worker is lost. A query that looks at rows one by one goes on at the file it was
//! reading. Any other runs again, and what was given before is made again to know that it is the same.
use super::{Away, Query, Running, Site, internal};
use crate::{
    columns::result,
    protocol::{ErrorCode, Outcome, ProtocolError, ResultFormat},
};
use arrow_array::RecordBatch;
use nabedra_columnar::operators::{Held, divide, held_bytes};
use nabedra_protocol::check::Column;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;

/// What JSON ends with when nobody asks for the next part.
const NO_NEXT: &[u8] = br#","next":null}"#;

/// The end of what was given of a result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Place {
    /// Which of several readers of the same result this is.
    pub shard: u32,
    pub shards: u32,
    /// The file of the last row, for a query that looks at rows one by one.
    file: u64,
    /// Rows given of that file, or of the whole result.
    rows: u64,
    /// A digest of all the parts given.
    given: [u8; 32],
    /// What the files of other systems were when it started.
    files: [u8; 32],
    /// How many rows the next part tries to have.
    size: u32,
    /// Nothing is left.
    pub end: bool,
}

impl Place {
    pub(crate) fn start(shard: u32, shards: u32) -> Self {
        Self {
            shard,
            shards,
            file: 0,
            rows: 0,
            given: [0; 32],
            files: [0; 32],
            size: 0,
            end: false,
        }
    }

    pub(crate) fn file(&self) -> usize {
        self.file as usize
    }
}

/// How a result is divided and written.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Parts {
    pub format: ResultFormat,
    pub rows: usize,
    pub bytes: usize,
    /// Bytes of a part with one row, which can't be divided.
    pub row_bytes: usize,
    /// Every part but the last has all its rows, or it is an error. Otherwise it has as many as fit.
    pub exact: bool,
    /// Leaves out a last part with fewer rows.
    pub drop_last: bool,
}

pub(crate) struct Part {
    /// Nothing after the last part, except that a result without rows has one part that says so.
    pub bytes: Option<Vec<u8>>,
    pub next: Place,
}

/// A query that is being read.
pub(crate) struct Reader {
    running: Running,
    columns: Vec<Column>,
    place: Place,
    ready: VecDeque<(u64, RecordBatch)>,
    count: usize,
    ended: bool,
    /// The memory of the rows that are ready.
    held: Held,
    bytes: usize,
}

impl Reader {
    /// Starts, or goes on after a place that another reader left. Called on a job of the pool, as the
    /// others.
    pub(crate) fn open(
        query: &Query,
        site: &Site,
        away: Away,
        place: &Place,
        parts: &Parts,
    ) -> Result<Self, ProtocolError> {
        let by_file = query.row_by_row();
        let files = query.tables.outside();
        if place.given != [0; 32] && place.files != files {
            return Err(ProtocolError::new(
                ErrorCode::Conflict,
                "the files that the query reads changed before all of its result was read. Run it again",
                Outcome::NotApplied,
            ));
        }
        let running = query.start_at(site, away, place)?;
        let mut reader = Self {
            held: running.steps[0].space.space.hold(),
            bytes: 0,
            running,
            columns: query.columns().to_vec(),
            place: Place::start(place.shard, place.shards),
            ready: VecDeque::new(),
            count: 0,
            ended: false,
        };
        if by_file {
            reader.place = place.clone();
            let mut left = place.rows;
            reader.place.rows = 0;
            reader.place.files = files;
            while left > 0 {
                if !reader.fill(1, usize::MAX)? {
                    return Err(changed());
                }
                let (file, batch) = reader.ready.front().expect("filled above");
                if *file != place.file {
                    return Err(changed());
                }
                let some = left.min(batch.num_rows() as u64) as usize;
                reader.take(some);
                left -= some as u64;
            }
            return Ok(reader);
        }
        reader.place.files = files;
        while reader.place.rows < place.rows {
            let part = reader.part(parts)?;
            if part.bytes.is_none() || part.next.end && !place.end {
                return Err(changed());
            }
        }
        let asked = Place {
            files,
            ..place.clone()
        };
        if reader.place != asked {
            return Err(changed());
        }
        Ok(reader)
    }

    /// What stops it from outside, while a job has it.
    pub(super) fn stop(&self) -> super::Stop {
        self.running.stop.clone()
    }

    /// Whether it runs among the short reads.
    pub(super) fn is_short(&self) -> bool {
        self.running.short
    }

    pub(crate) fn at(&self, place: &Place) -> bool {
        self.place == *place
    }

    /// Whether it costs little to stop and open it again at the same place.
    pub(crate) fn cheap(&self) -> bool {
        self.running.by_file()
    }

    /// Gives back the memory of the job that started it, which ends.
    pub(crate) fn outlive_job(&self) -> Result<(), ProtocolError> {
        self.running.outlive_job()
    }

    pub(crate) fn report(&self) -> Option<super::Report> {
        (self.ended && self.count == 0).then(|| self.running.report())
    }

    /// Reads until there are this many rows or bytes, or all there are. It says whether there are enough
    /// rows.
    fn fill(&mut self, rows: usize, bytes: usize) -> Result<bool, ProtocolError> {
        while self.count < rows && self.bytes < bytes && !self.ended {
            let Some((file, mut batch)) = self.running.next()? else {
                self.ended = true;
                break;
            };
            if self.place.shards > 1 && !self.running.by_file() {
                // The same rows go to the same reader, whatever order each run gives them in.
                let all: Vec<usize> = (0..batch.num_columns()).collect();
                batch = divide(&batch, &all, self.place.shards as usize)
                    .map_err(|error| internal(&error))?
                    .swap_remove(self.place.shard as usize);
            }
            if batch.num_rows() > 0 {
                self.count += batch.num_rows();
                self.bytes += held_bytes(&batch);
                self.held.need(self.bytes).map_err(super::told)?;
                self.ready.push_back((file, batch));
            }
        }
        Ok(self.count >= rows)
    }

    /// The first rows, which stay.
    fn first(&self, mut rows: usize) -> Vec<RecordBatch> {
        let mut found = Vec::new();
        for (_, batch) in &self.ready {
            if rows == 0 {
                break;
            }
            let some = rows.min(batch.num_rows());
            found.push(batch.slice(0, some));
            rows -= some;
        }
        found
    }

    fn take(&mut self, mut rows: usize) {
        self.count -= rows;
        while rows > 0 {
            let (file, batch) = self.ready.front_mut().expect("no more than there are");
            let some = rows.min(batch.num_rows());
            if self.running.by_file() && self.place.file != *file {
                (self.place.file, self.place.rows) = (*file, 0);
            }
            self.place.rows += some as u64;
            rows -= some;
            if some == batch.num_rows() {
                self.bytes = self.bytes.saturating_sub(held_bytes(batch));
                self.ready.pop_front();
            } else {
                let rest = batch.slice(some, batch.num_rows() - some);
                self.bytes = self.bytes.saturating_sub(held_bytes(batch)) + held_bytes(&rest);
                *batch = rest;
            }
        }
        self.held.set(self.bytes);
    }

    pub(crate) fn part(&mut self, parts: &Parts) -> Result<Part, ProtocolError> {
        let wanted = match self.place.size {
            0 => parts.rows,
            size if !parts.exact => parts.rows.min(size as usize),
            _ => parts.rows,
        };
        // How many rows a part has must not depend on the batches they come in, because the query can run
        // again to go on after it. So it is `wanted`, or that halved until it fits.
        let mut wanted = wanted;
        let mut enough = 2 * parts.row_bytes.max(parts.bytes);
        // One more, to know whether this part is the last.
        while !self.fill(wanted + 1, enough)? && !self.ended {
            // These are many bytes already. When they don't fit, those with more rows don't either.
            match self.encode(self.count, parts) {
                Ok(_) => enough = 2 * self.bytes,
                Err(error)
                    if error.code == ErrorCode::LimitExceeded && !parts.exact && wanted > 1 =>
                {
                    wanted = wanted.div_ceil(2);
                }
                Err(error) => return Err(error),
            }
        }
        let mut rows = wanted.min(self.count);
        let nothing = rows == 0 && (parts.exact || self.place.given != [0; 32]);
        if nothing || parts.drop_last && rows < parts.rows {
            self.place.end = true;
            return Ok(Part {
                bytes: None,
                next: self.place.clone(),
            });
        }
        let bytes = loop {
            match self.encode(rows, parts) {
                Err(error)
                    if error.code == ErrorCode::LimitExceeded && !parts.exact && rows > 1 =>
                {
                    while wanted >= rows {
                        wanted = wanted.div_ceil(2);
                    }
                    rows = wanted;
                }
                other => break other?,
            }
        };
        self.take(rows);
        if !parts.exact {
            let fits = parts.bytes as u64 * 7 / 8 * rows.max(1) as u64 / bytes.len() as u64;
            self.place.size = fits.clamp(1, parts.rows as u64) as u32;
        }
        let mut given = Sha256::new();
        given.update(self.place.given);
        given.update(Sha256::digest(&bytes));
        self.place.given = given.finalize().into();
        self.place.end = self.ended && self.count == 0;
        Ok(Part {
            bytes: Some(bytes),
            next: self.place.clone(),
        })
    }

    fn encode(&self, rows: usize, parts: &Parts) -> Result<Vec<u8>, ProtocolError> {
        let batches = self.first(rows);
        let most = if rows > 1 {
            parts.bytes
        } else {
            parts.row_bytes
        };
        match parts.format {
            ResultFormat::Json => {
                let limit = most + NO_NEXT.len();
                let mut bytes = result::json(&self.columns, &batches, None, limit)?;
                bytes.truncate(bytes.len() - NO_NEXT.len());
                bytes.push(b'}');
                Ok(bytes)
            }
            ResultFormat::Arrow => {
                // Clients expect one batch in each part.
                let one = match batches.as_slice() {
                    [] => None,
                    [first, ..] => Some(
                        arrow_select::concat::concat_batches(first.schema_ref(), &batches)
                            .map_err(|error| internal(&error))?,
                    ),
                };
                result::arrow(&self.columns, one.as_slice(), most)
            }
        }
    }
}

/// Adds what asks for the next part to one written as JSON.
pub(crate) fn with_next(mut part: Vec<u8>, next: Option<&str>) -> Vec<u8> {
    part.pop();
    part.extend_from_slice(br#","next":"#);
    match next {
        // Its characters are those of identifiers and numbers, which JSON writes as they are.
        Some(next) => {
            part.push(b'"');
            part.extend_from_slice(next.as_bytes());
            part.push(b'"');
        }
        None => part.extend_from_slice(b"null"),
    }
    part.push(b'}');
    part
}

fn changed() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "the worker that had the rest of this result is gone, and the query gives its rows in another \
         order now. Run it again, with a sort that decides the order of every row",
        Outcome::NotApplied,
    )
}
