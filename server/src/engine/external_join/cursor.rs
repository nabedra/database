use super::{
    allocate,
    codec::Cells,
    corrupt, limit,
    sort::{RunReader, SortedRun},
};
use crate::engine::equijoin::JoinError;
use std::{
    cmp::Ordering,
    io::{self, Write},
};
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Search {
        left: u64,
        right: u64,
    },
    Match {
        left: u64,
        right: u64,
        right_start: u64,
    },
    End,
}

/// Private in-process position in a particular pair of immutable scratch runs.
/// The two offsets resume within a duplicate key without repeating a prefix.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct SpillCursor {
    join: Uuid,
    position: Position,
}

#[derive(Clone, Copy)]
pub(crate) struct PageBounds {
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
    pub(crate) workspace_bytes: usize,
}

pub(crate) struct SpillPage {
    pub(crate) json: Vec<u8>,
    pub(crate) rows: usize,
    pub(crate) next: Option<SpillCursor>,
}

pub(crate) struct SpilledJoin {
    id: Uuid,
    left: SortedRun,
    right: SortedRun,
}

impl SpilledJoin {
    pub(crate) fn new(left: SortedRun, right: SortedRun) -> Self {
        Self {
            id: nabedra_rt::ids::uuid_v4(),
            left,
            right,
        }
    }

    pub(crate) fn start(&self) -> SpillCursor {
        SpillCursor {
            join: self.id,
            position: Position::Search { left: 0, right: 0 },
        }
    }

    pub(crate) fn collect(
        &self,
        bytes: usize,
        workspace_bytes: usize,
    ) -> Result<Vec<u8>, JoinError> {
        let bounds = PageBounds {
            rows: usize::MAX,
            bytes,
            workspace_bytes,
        };
        let page = self.read_page(self.start(), bounds)?;
        if page.next.is_some() {
            return Err(limit("join output exceeds the full-result byte budget"));
        }
        Ok(page.json)
    }

    pub(super) fn reader_bytes(&self) -> Result<usize, JoinError> {
        // Two right readers let us compare a new outer row to the stable
        // bucket anchor without retaining its decoded key or materializing the bucket.
        self.left
            .limits
            .reader_bytes(1)?
            .checked_add(self.right.limits.reader_bytes(2)?)
            .ok_or_else(|| limit("local join readers exceed workspace"))
    }

    pub(super) fn pairs(&self, cursor: SpillCursor) -> Result<PairReader, JoinError> {
        if cursor.join != self.id {
            return Err(corrupt());
        }
        Ok(PairReader {
            cursor,
            left: self.left.reader()?,
            right: self.right.reader()?,
            anchor: self.right.reader()?,
        })
    }

    /// Encode exact JSON tuple pairs, returning a continuation only inside this
    /// local operation. The caller budgets the page and readers together.
    pub(crate) fn read_page(
        &self,
        cursor: SpillCursor,
        bounds: PageBounds,
    ) -> Result<SpillPage, JoinError> {
        if bounds.rows == 0
            || bounds.bytes < 2
            || self
                .reader_bytes()?
                .checked_add(bounds.bytes)
                .is_none_or(|n| n > bounds.workspace_bytes)
        {
            return Err(limit("local join page exceeds workspace"));
        }
        let mut reader = self.pairs(cursor)?;
        encode_page(bounds, |json, rows| {
            let before = reader.cursor;
            let Some(pair) = reader.next_pair()? else {
                return Ok((None, false));
            };
            if !append_json(json, rows, bounds.bytes, &(pair.left, pair.right))? {
                return Ok((Some(before), false));
            }
            Ok((Some(reader.cursor), true))
        })
        .map(|(json, rows, next)| SpillPage { json, rows, next })
    }
}

pub(super) struct PairReader {
    cursor: SpillCursor,
    left: RunReader,
    right: RunReader,
    anchor: RunReader,
}

pub(super) struct Pair<'a> {
    pub(super) left: Cells<'a>,
    pub(super) right: Cells<'a>,
}

impl PairReader {
    pub(super) fn next_pair(&mut self) -> Result<Option<Pair<'_>>, JoinError> {
        loop {
            self.cursor.position = match self.cursor.position {
                Position::End => return Ok(None),
                Position::Search { left, right } => {
                    if !self.left.read_at(left)? || !self.right.read_at(right)? {
                        Position::End
                    } else {
                        match self.left.record().compare_key(self.right.record()) {
                            Ordering::Less => Position::Search {
                                left: self.left.next(),
                                right,
                            },
                            Ordering::Greater => Position::Search {
                                left,
                                right: self.right.next(),
                            },
                            Ordering::Equal => Position::Match {
                                left,
                                right,
                                right_start: right,
                            },
                        }
                    }
                }
                Position::Match {
                    left,
                    right,
                    right_start,
                } => {
                    if !self.left.read_at(left)? {
                        return Err(corrupt());
                    }
                    if self.right.read_at(right)?
                        && self.left.record().compare_key(self.right.record()) == Ordering::Equal
                    {
                        self.cursor.position = Position::Match {
                            left,
                            right: self.right.next(),
                            right_start,
                        };
                        return Ok(Some(Pair {
                            left: self.left.record().values,
                            right: self.right.record().values,
                        }));
                    }
                    let left = self.left.next();
                    if self.left.read_at(left)?
                        && self.anchor.read_at(right_start)?
                        && self.left.record().compare_key(self.anchor.record()) == Ordering::Equal
                    {
                        Position::Match {
                            left,
                            right: right_start,
                            right_start,
                        }
                    } else {
                        Position::Search { left, right }
                    }
                }
            };
        }
    }
}

struct BoundedWriter<'a> {
    output: &'a mut Vec<u8>,
    limit: usize,
    full: bool,
}

impl Write for BoundedWriter<'_> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.len() > self.limit - self.output.len() {
            self.full = true;
            return Err(io::Error::other("join page is full"));
        }
        self.output.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn append_json<T: serde::Serialize>(
    json: &mut Vec<u8>,
    rows: usize,
    bytes: usize,
    row: &T,
) -> Result<bool, JoinError> {
    if json.len() == bytes - 1 {
        return Ok(false);
    }
    let before = json.len();
    if rows > 0 {
        json.push(b',');
    }
    let mut writer = BoundedWriter {
        output: json,
        limit: bytes - 1,
        full: false,
    };
    match serde_json::to_writer(&mut writer, row) {
        Ok(()) => Ok(true),
        Err(_) if writer.full => {
            writer.output.truncate(before);
            Ok(false)
        }
        Err(_) => Err(corrupt()),
    }
}

pub(super) fn encode_page<C>(
    bounds: PageBounds,
    mut add: impl FnMut(&mut Vec<u8>, usize) -> Result<(Option<C>, bool), JoinError>,
) -> Result<(Vec<u8>, usize, Option<C>), JoinError> {
    let mut json = allocate(bounds.bytes)?;
    json.push(b'[');
    let mut next;
    let mut rows = 0;
    loop {
        let (position, added) = add(&mut json, rows)?;
        next = position;
        if !added {
            if rows == 0 && next.is_some() {
                return Err(limit("one joined row exceeds the page byte budget"));
            }
            break;
        }
        rows += 1;
        if rows == bounds.rows {
            break;
        }
    }
    json.push(b']');
    Ok((json, rows, next))
}
