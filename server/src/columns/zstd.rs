//! Reads Zstandard, which RFC 8878 describes: pages of Parquet files, and whole CSV and JSON files.
use super::unpack::{Unpack, damaged, eof};
use std::{
    hash::Hasher,
    io::{BufRead, Result},
};
use twox_hash::XxHash64;

/// A copy of a file that is read piece by piece reaches back this far at most. The format asks every
/// reader for that much, and only `--long` and `--ultra` go beyond it.
pub(super) const MAX_WINDOW: usize = 8 << 20;
const MAX_BLOCK: usize = 128 << 10;
/// Bytes that are copied at once, and that can be written after the end for it.
const SPARE: usize = 16;
/// How much room for bytes is made at once.
pub(super) const ROOM: usize = 16 << 10;

pub(super) struct Zstd<R> {
    input: R,
    state: State,
    /// The bytes of a block.
    block: Vec<u8>,
    tables: Tables,
}

enum State {
    /// Before a frame. The first one has to be there.
    Start {
        first: bool,
    },
    Blocks(Frame),
    End,
}

struct Frame {
    window: usize,
    /// How many bytes the frame says it has.
    expected: Option<u64>,
    made: u64,
    hash: Option<XxHash64>,
}

/// What a block can take from the ones before it.
struct Tables {
    huffman: Huffman,
    literal: Fse,
    offset: Fse,
    matched: Fse,
    recent: [usize; 3],
    literals: Vec<u8>,
}

impl<R: BufRead> Zstd<R> {
    pub fn new(input: R) -> Self {
        Self {
            input,
            state: State::Start { first: true },
            block: Vec::new(),
            tables: Tables {
                huffman: Huffman::default(),
                literal: Fse::default(),
                offset: Fse::default(),
                matched: Fse::default(),
                recent: [1, 4, 8],
                literals: Vec::new(),
            },
        }
    }

    /// Reads bytes into `block`.
    fn read(&mut self, count: usize) -> Result<()> {
        self.block.clear();
        self.block.try_reserve(count)?;
        let mut left = count;
        while left != 0 {
            let input = self.input.fill_buf()?;
            let some = left.min(input.len());
            if some == 0 {
                return Err(eof());
            }
            self.block.extend_from_slice(&input[..some]);
            self.input.consume(some);
            left -= some;
        }
        Ok(())
    }

    fn number(&mut self, bytes: usize) -> Result<u64> {
        self.read(bytes)?;
        Ok(little(&self.block))
    }

    fn frame(&mut self, first: bool, hard: usize) -> Result<State> {
        if !first && self.input.fill_buf()?.is_empty() {
            return Ok(State::End);
        }
        let magic = self.number(4)?;
        if magic & 0xffff_fff0 == 0x184d_2a50 {
            // For other readers.
            let mut left = self.number(4)? as usize;
            while left != 0 {
                let some = left.min(self.input.fill_buf()?.len());
                if some == 0 {
                    return Err(eof());
                }
                self.input.consume(some);
                left -= some;
            }
            return Ok(State::Start { first });
        }
        if magic != 0xfd2f_b528 {
            return Err(damaged());
        }
        let about = self.number(1)?;
        let single = about & 32 != 0;
        if about & 8 != 0 {
            return Err(damaged());
        }
        let window = if single {
            None
        } else {
            let byte = self.number(1)?;
            let base = 1u64 << (10 + (byte >> 3));
            Some(base + base / 8 * (byte & 7))
        };
        let dictionary = self.number([0, 1, 2, 4][about as usize & 3])?;
        if dictionary != 0 {
            return Err(std::io::Error::other(
                "it was compressed with a dictionary, which it doesn't bring",
            ));
        }
        let expected = match (about >> 6, single) {
            (0, false) => None,
            (0, true) => Some(self.number(1)?),
            (1, _) => Some(self.number(2)? + 256),
            (2, _) => Some(self.number(4)?),
            _ => Some(self.number(8)?),
        };
        let window = window.or(expected).unwrap_or_default();
        // All that was made is there when the end is known.
        let window = match hard {
            usize::MAX if window > MAX_WINDOW as u64 => {
                return Err(std::io::Error::other(
                    "it was compressed with a window of more than 8 MiB. Compress it without --long and \
                     --ultra",
                ));
            }
            _ => usize::try_from(window).unwrap_or(usize::MAX),
        };
        self.tables.forget();
        Ok(State::Blocks(Frame {
            window,
            expected,
            made: 0,
            hash: (about & 4 != 0).then(|| XxHash64::with_seed(0)),
        }))
    }

    /// Whether it was the last block of the frame.
    fn next_block(&mut self, frame: &mut Frame, out: &mut Vec<u8>, hard: usize) -> Result<bool> {
        let header = self.number(3)? as usize;
        let (last, size) = (header & 1 == 1, header >> 3);
        let most = frame.window.min(MAX_BLOCK);
        let room = hard - out.len();
        let start = out.len();
        match header >> 1 & 3 {
            _ if size > most => return Err(damaged()),
            0 if size <= room => {
                self.read(size)?;
                out.try_reserve(size)?;
                out.extend_from_slice(&self.block);
            }
            1 if size <= room => {
                self.read(1)?;
                out.try_reserve(size)?;
                out.resize(start + size, self.block[0]);
            }
            2 => {
                self.read(size)?;
                let known = (frame.made as usize).min(frame.window);
                self.tables
                    .block(&self.block, out, most.min(room), known, frame.window)?;
            }
            _ => return Err(damaged()),
        }
        let new = &out[start..];
        frame.made += new.len() as u64;
        if let Some(hash) = &mut frame.hash {
            hash.write(new);
        }
        if frame.expected.is_some_and(|expected| frame.made > expected) {
            return Err(damaged());
        }
        if last {
            if frame
                .expected
                .is_some_and(|expected| frame.made != expected)
            {
                return Err(damaged());
            }
            if let Some(hash) = frame.hash.take()
                && self.number(4)? != hash.finish() & 0xffff_ffff
            {
                return Err(damaged());
            }
        }
        Ok(last)
    }
}

impl<R: BufRead> Unpack for Zstd<R> {
    fn window(&self) -> usize {
        match &self.state {
            State::Blocks(frame) => frame.window,
            _ => 0,
        }
    }

    fn unpack(&mut self, out: &mut Vec<u8>, soft: usize, hard: usize) -> Result<bool> {
        while out.len() < soft {
            self.state = match std::mem::replace(&mut self.state, State::End) {
                State::Start { first } => self.frame(first, hard)?,
                State::Blocks(mut frame) => match self.next_block(&mut frame, out, hard)? {
                    true => State::Start { first: false },
                    false => State::Blocks(frame),
                },
                State::End => return Ok(true),
            };
        }
        Ok(false)
    }
}

fn little(bytes: &[u8]) -> u64 {
    let bytes = bytes.iter().rev();
    bytes.fold(0, |number, byte| number << 8 | u64::from(*byte))
}

impl Tables {
    /// A frame starts without the tables of the one before.
    fn forget(&mut self) {
        self.huffman.bits = 0;
        self.literal.states.clear();
        self.offset.states.clear();
        self.matched.states.clear();
        self.recent = [1, 4, 8];
    }

    /// `known` is how much of the frame is in `out`, up to its window.
    fn block(
        &mut self,
        block: &[u8],
        out: &mut Vec<u8>,
        most: usize,
        known: usize,
        window: usize,
    ) -> Result<()> {
        let rest = self.read_literals(block, most)?;
        let (count, rest) = match rest {
            [] => return Err(eof()),
            [0, rest @ ..] => (0, rest),
            [255, low, high, rest @ ..] => {
                (usize::from(*low) + (usize::from(*high) << 8) + 0x7f00, rest)
            }
            [first @ 128..=254, second, rest @ ..] => (
                (usize::from(*first) - 128) * 256 + usize::from(*second),
                rest,
            ),
            [first @ 1..=127, rest @ ..] => (usize::from(*first), rest),
            _ => return Err(eof()),
        };
        if count == 0 {
            if !rest.is_empty() || self.literals.len() > most {
                return Err(damaged());
            }
            out.try_reserve(self.literals.len())?;
            out.extend_from_slice(&self.literals);
            return Ok(());
        }
        let (modes, mut rest) = rest.split_first().ok_or_else(eof)?;
        if modes & 3 != 0 {
            return Err(damaged());
        }
        self.literal
            .choose(modes >> 6, &mut rest, &LITERAL_SHARES, 6, 9, 35)?;
        self.offset
            .choose(modes >> 4 & 3, &mut rest, &OFFSET_SHARES, 5, 8, 31)?;
        self.matched
            .choose(modes >> 2 & 3, &mut rest, &MATCH_SHARES, 6, 9, 52)?;
        self.sequences(Back::new(rest)?, count, out, most, known, window)
    }

    /// Puts literals and copies in turn after `out`, whose length is where the room for more ends
    /// meanwhile.
    fn sequences(
        &mut self,
        mut bits: Back<'_>,
        count: usize,
        out: &mut Vec<u8>,
        most: usize,
        known: usize,
        window: usize,
    ) -> Result<()> {
        let start = out.len();
        let mut at = start;
        let mut taken = 0;
        let mut literal = self.literal.start(&mut bits);
        let mut offset = self.offset.start(&mut bits);
        let mut matched = self.matched.start(&mut bits);
        for left in (0..count).rev() {
            let far = u32::from(offset.symbol);
            let value = (1usize << far) + bits.take(far) as usize;
            let (base, extra) = MATCHES[usize::from(matched.symbol)];
            let length = base as usize + bits.take(u32::from(extra)) as usize;
            let (base, extra) = LITERALS[usize::from(literal.symbol)];
            let plain = base as usize + bits.take(u32::from(extra)) as usize;
            if left != 0 {
                literal = self.literal.next(literal, &mut bits);
                matched = self.matched.next(matched, &mut bits);
                offset = self.offset.next(offset, &mut bits);
            }
            if bits.left < 0 || plain + length > most - (at - start) {
                return Err(damaged());
            }
            let distance = self.distance(value, plain == 0)?;
            let end = at + plain + length;
            if end + SPARE > out.len() {
                let more = (end + SPARE - out.len()).max(ROOM);
                out.try_reserve(more)?;
                out.resize(out.len() + more, 0);
            }
            let literals = self.literals.get(taken..).ok_or_else(damaged)?;
            match (literals.first_chunk::<SPARE>(), plain <= SPARE) {
                (Some(some), true) => out[at..at + SPARE].copy_from_slice(some),
                _ => {
                    let piece = literals.get(..plain).ok_or_else(damaged)?;
                    out[at..at + plain].copy_from_slice(piece);
                }
            }
            taken += plain;
            at += plain;
            if distance > (known + at - start).min(window).min(at) {
                return Err(damaged());
            }
            let from = at - distance;
            if distance >= SPARE {
                // What is copied too much is written over by what comes next.
                for step in (0..length).step_by(SPARE) {
                    let some: [u8; SPARE] = out[from + step..from + step + SPARE]
                        .try_into()
                        .expect("as many bytes");
                    out[at + step..at + step + SPARE].copy_from_slice(&some);
                }
            } else if distance == 1 {
                let byte = out[from];
                out[at..end].fill(byte);
            } else {
                for step in 0..length {
                    out[at + step] = out[from + step];
                }
            }
            at = end;
        }
        if bits.left != 0 {
            return Err(damaged());
        }
        let piece = self.literals.get(taken..).ok_or_else(damaged)?;
        if piece.len() > most - (at - start) {
            return Err(damaged());
        }
        out.truncate(at);
        out.try_reserve(piece.len())?;
        out.extend_from_slice(piece);
        Ok(())
    }

    /// How far back a copy starts, which can be one of the last three.
    #[inline]
    fn distance(&mut self, value: usize, no_literals: bool) -> Result<usize> {
        let recent = &mut self.recent;
        if value > 3 {
            *recent = [value - 3, recent[0], recent[1]];
            return Ok(recent[0]);
        }
        let at = value - 1 + usize::from(no_literals);
        let distance = match at {
            3 => recent[0] - 1,
            _ => recent[at],
        };
        if distance == 0 {
            return Err(damaged());
        }
        match at {
            0 => {}
            1 => *recent = [distance, recent[0], recent[2]],
            _ => *recent = [distance, recent[0], recent[1]],
        }
        Ok(distance)
    }

    /// Reads the literals of a block, and gives what comes after them.
    fn read_literals<'a>(&mut self, block: &'a [u8], most: usize) -> Result<&'a [u8]> {
        let first = *block.first().ok_or_else(eof)?;
        let (kind, format) = (first & 3, first >> 2 & 3);
        let header = |bytes: usize| block.get(..bytes).map(little).ok_or_else(eof);
        self.literals.clear();
        if kind < 2 {
            let (bytes, size) = match format {
                0 | 2 => (1, header(1)? >> 3),
                1 => (2, header(2)? >> 4),
                _ => (3, header(3)? >> 4),
            };
            let size = size as usize;
            if size > most {
                return Err(damaged());
            }
            self.literals.try_reserve(size)?;
            let rest = &block[bytes..];
            if kind == 0 {
                let (literals, rest) = rest.split_at_checked(size).ok_or_else(eof)?;
                self.literals.extend_from_slice(literals);
                return Ok(rest);
            }
            let (byte, rest) = rest.split_first().ok_or_else(eof)?;
            self.literals.resize(size, *byte);
            return Ok(rest);
        }
        let (bytes, width) = match format {
            0 | 1 => (3, 10),
            2 => (4, 14),
            _ => (5, 18),
        };
        let sizes = header(bytes)? >> 4;
        let mask = (1 << width) - 1;
        let (size, packed) = ((sizes & mask) as usize, (sizes >> width & mask) as usize);
        if size > most {
            return Err(damaged());
        }
        let (mut packed, rest) = block[bytes..].split_at_checked(packed).ok_or_else(eof)?;
        if kind == 2 {
            packed = self.huffman.set(packed)?;
        } else if self.huffman.bits == 0 {
            return Err(damaged());
        }
        self.literals.try_reserve(size)?;
        if format == 0 {
            self.huffman.read(packed, size, &mut self.literals)?;
            return Ok(rest);
        }
        let (jumps, packed) = packed.split_at_checked(6).ok_or_else(eof)?;
        let each = size.div_ceil(4);
        let last = size.checked_sub(3 * each).ok_or_else(damaged)?;
        let mut packed = packed;
        for jump in jumps.chunks_exact(2) {
            let (one, others) = packed
                .split_at_checked(little(jump) as usize)
                .ok_or_else(eof)?;
            self.huffman.read(one, each, &mut self.literals)?;
            packed = others;
        }
        self.huffman.read(packed, last, &mut self.literals)?;
        Ok(rest)
    }
}

/// Bits that are read from the last one to the first.
struct Back<'a> {
    bytes: &'a [u8],
    /// How many bits are left. Less than none when more were read than there are.
    left: isize,
}

impl<'a> Back<'a> {
    fn new(bytes: &'a [u8]) -> Result<Self> {
        // The highest bit that is set says where they start.
        let last = bytes
            .last()
            .filter(|last| **last != 0)
            .ok_or_else(damaged)?;
        Ok(Self {
            bytes,
            left: bytes.len() as isize * 8 - 1 - last.leading_zeros() as isize,
        })
    }

    /// The next bits, without taking them. At most 56, and zeros after the end.
    #[inline(always)]
    fn peek(&self, count: u32) -> u64 {
        let at = self.left - count as isize;
        let byte = (at / 8) as usize;
        if at >= 0
            && let Some(eight) = self.bytes.get(byte..byte + 8)
        {
            let word = u64::from_le_bytes(eight.try_into().expect("eight bytes"));
            return word >> (at % 8) & ((1 << count) - 1);
        }
        self.peek_at_the_start(count)
    }

    #[cold]
    fn peek_at_the_start(&self, count: u32) -> u64 {
        let at = self.left - count as isize;
        let mask = (1u64 << count) - 1;
        if at >= 0 {
            return little(&self.bytes[at as usize / 8..]) >> (at % 8) & mask;
        }
        if self.left <= 0 {
            return 0;
        }
        let short = little(&self.bytes[..self.bytes.len().min(8)]);
        (short & ((1 << self.left) - 1)) << -at & mask
    }

    #[inline(always)]
    fn take(&mut self, count: u32) -> u64 {
        let value = self.peek(count);
        self.left -= count as isize;
        value
    }
}

/// Bits of a table, the lowest of each byte first.
struct Forward<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Forward<'_> {
    fn take(&mut self, count: usize) -> Result<u32> {
        let end = self.at + count;
        if end > self.bytes.len() * 8 {
            return Err(eof());
        }
        let first = self.at / 8;
        let last = self.bytes.len().min(first + 4);
        let word = little(&self.bytes[first..last]) as u32;
        let value = word >> (self.at % 8) & ((1 << count) - 1);
        self.at = end;
        Ok(value)
    }
}

/// A Huffman code of the literals, by the next bits of the input.
#[derive(Default)]
struct Huffman {
    /// How many bits the longest code has. None is there while it is zero.
    bits: u32,
    /// Symbol and length.
    table: Vec<(u8, u8)>,
}

impl Huffman {
    const MOST: u32 = 11;

    /// Reads the code, and gives the rest.
    fn set<'a>(&mut self, bytes: &'a [u8]) -> Result<&'a [u8]> {
        self.bits = 0;
        let (header, rest) = bytes.split_first().ok_or_else(eof)?;
        let header = usize::from(*header);
        let mut weights = [0u8; 256];
        let (count, rest) = if header < 128 {
            let (packed, rest) = rest.split_at_checked(header).ok_or_else(eof)?;
            (Self::weights(packed, &mut weights)?, rest)
        } else {
            let count = header - 127;
            let (packed, rest) = rest.split_at_checked(count.div_ceil(2)).ok_or_else(eof)?;
            for (at, weight) in weights[..count].iter_mut().enumerate() {
                *weight = packed[at / 2] >> (4 * (1 - at % 2)) & 15;
            }
            (count, rest)
        };
        let mut sum = 0u32;
        for weight in &weights[..count] {
            if u32::from(*weight) > Self::MOST {
                return Err(damaged());
            }
            sum += (1 << weight) >> 1;
        }
        if sum == 0 {
            return Err(damaged());
        }
        // The last weight isn't written, because it is what fills the code.
        let bits = sum.ilog2() + 1;
        let missing = (1 << bits) - sum;
        if bits > Self::MOST || !missing.is_power_of_two() {
            return Err(damaged());
        }
        weights[count] = missing.ilog2() as u8 + 1;
        self.table.clear();
        self.table.try_reserve(1 << bits)?;
        for weight in 1..=bits as u8 {
            for (symbol, _) in weights[..=count]
                .iter()
                .enumerate()
                .filter(|(_, one)| **one == weight)
            {
                let entry = (symbol as u8, bits as u8 + 1 - weight);
                let end = self.table.len() + (1 << weight >> 1);
                self.table.resize(end, entry);
            }
        }
        if self.table.len() != 1 << bits {
            return Err(damaged());
        }
        self.bits = bits;
        Ok(rest)
    }

    /// The weights are packed with a code of their own.
    fn weights(packed: &[u8], weights: &mut [u8; 256]) -> Result<usize> {
        let mut fse = Fse::default();
        let mut rest = packed;
        fse.read(&mut rest, 6, 255)?;
        let mut bits = Back::new(rest)?;
        let mut one = fse.start(&mut bits);
        let mut two = fse.start(&mut bits);
        if bits.left < 0 {
            return Err(damaged());
        }
        let mut count = 0;
        loop {
            // One is left for the weight that isn't written.
            if count >= 254 {
                return Err(damaged());
            }
            weights[count] = one.symbol;
            count += 1;
            one = fse.next(one, &mut bits);
            if bits.left < 0 {
                weights[count] = two.symbol;
                return Ok(count + 1);
            }
            std::mem::swap(&mut one, &mut two);
        }
    }

    fn read(&self, bytes: &[u8], count: usize, out: &mut Vec<u8>) -> Result<()> {
        let mut bits = Back::new(bytes)?;
        let size = self.bits;
        let table = &self.table[..1 << size];
        let end = out.len() + count;
        // Four codes have 44 bits at most.
        while end - out.len() >= 4 && bits.left >= 56 {
            let word = bits.peek(56);
            let mut used = 0;
            let mut four = [0; 4];
            for byte in &mut four {
                let at = word >> (56 - size - used) & ((1 << size) - 1);
                let (symbol, length) = table[at as usize];
                *byte = symbol;
                used += u32::from(length);
            }
            bits.left -= used as isize;
            out.extend_from_slice(&four);
        }
        while out.len() < end {
            let (symbol, length) = table[bits.peek(size) as usize];
            bits.left -= length as isize;
            if bits.left < 0 {
                return Err(damaged());
            }
            out.push(symbol);
        }
        if bits.left != 0 {
            return Err(damaged());
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default)]
struct FseState {
    /// What the next state is counted from, and how many bits are added to it.
    next: u16,
    bits: u8,
    symbol: u8,
}

/// A table of finite state entropy, which numbers its symbols by the state it is in.
#[derive(Default)]
struct Fse {
    /// None before the first block that brings one.
    states: Vec<FseState>,
    log: u32,
}

impl Fse {
    /// Reads the table of a block, or takes the one that everybody knows or that is there already.
    fn choose(
        &mut self,
        mode: u8,
        rest: &mut &[u8],
        known: &[i16],
        log: u32,
        most_log: u32,
        most_symbol: usize,
    ) -> Result<()> {
        match mode {
            0 => self.build(known, log),
            1 => {
                let (symbol, after) = rest.split_first().ok_or_else(eof)?;
                if usize::from(*symbol) > most_symbol {
                    return Err(damaged());
                }
                *rest = after;
                self.log = 0;
                self.states.clear();
                self.states.push(FseState {
                    symbol: *symbol,
                    ..FseState::default()
                });
                Ok(())
            }
            2 => self.read(rest, most_log, most_symbol),
            _ if self.states.is_empty() => Err(damaged()),
            _ => Ok(()),
        }
    }

    fn read(&mut self, rest: &mut &[u8], most_log: u32, most_symbol: usize) -> Result<()> {
        let mut bits = Forward { bytes: rest, at: 0 };
        let log = bits.take(4)? + 5;
        if log > most_log {
            return Err(damaged());
        }
        let mut shares = [0i16; 256];
        let mut count = 0;
        let mut left = 1i32 << log;
        while left > 0 {
            if count > most_symbol {
                return Err(damaged());
            }
            // The smaller values take one bit less.
            let width = (left + 1).ilog2() as usize + 1;
            let short = bits.take(width - 1)? as i32;
            let spare = (1 << width) - 1 - (left + 1);
            let value = if short < spare {
                short
            } else {
                let long = short | (bits.take(1)? as i32) << (width - 1);
                if long >= 1 << (width - 1) {
                    long - spare
                } else {
                    long
                }
            };
            let share = value - 1;
            left -= share.abs();
            shares[count] = share as i16;
            count += 1;
            if share == 0 {
                loop {
                    let zeros = bits.take(2)? as usize;
                    count += zeros;
                    if count > most_symbol + 1 {
                        return Err(damaged());
                    }
                    if zeros != 3 {
                        break;
                    }
                }
            }
        }
        if left != 0 {
            return Err(damaged());
        }
        *rest = &rest[bits.at.div_ceil(8)..];
        self.build(&shares[..count], log)
    }

    fn build(&mut self, shares: &[i16], log: u32) -> Result<()> {
        let size = 1usize << log;
        self.states.clear();
        self.states.try_reserve(size)?;
        self.states.resize(size, FseState::default());
        self.log = log;
        let mut counts = [0u16; 256];
        let mut high = size;
        for (symbol, share) in shares.iter().enumerate() {
            counts[symbol] = share.unsigned_abs();
            // Rarer than one state in all of them.
            if *share == -1 {
                high -= 1;
                self.states[high].symbol = symbol as u8;
            }
        }
        let step = (size >> 1) + (size >> 3) + 3;
        let mut at = 0;
        for (symbol, share) in shares.iter().enumerate() {
            for _ in 0..(*share).max(0) {
                self.states[at].symbol = symbol as u8;
                at = (at + step) % size;
                while at >= high {
                    at = (at + step) % size;
                }
            }
        }
        if at != 0 {
            return Err(damaged());
        }
        for state in &mut self.states {
            let count = &mut counts[usize::from(state.symbol)];
            let bits = log - count.ilog2();
            state.bits = bits as u8;
            state.next = ((u32::from(*count) << bits) - size as u32) as u16;
            *count += 1;
        }
        Ok(())
    }

    #[inline]
    fn start(&self, bits: &mut Back<'_>) -> FseState {
        self.states[bits.take(self.log) as usize]
    }

    #[inline(always)]
    fn next(&self, state: FseState, bits: &mut Back<'_>) -> FseState {
        let at = usize::from(state.next) + bits.take(u32::from(state.bits)) as usize;
        self.states[at]
    }
}

/// How many of the states each symbol has when a block brings no table.
const LITERAL_SHARES: [i16; 36] = [
    4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1,
    -1, -1, -1, -1,
];
const OFFSET_SHARES: [i16; 29] = [
    1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1,
];
const MATCH_SHARES: [i16; 53] = [
    1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1,
];

/// How many bytes each symbol stands for, and how many bits are added to it.
const LITERALS: [(u32, u8); 36] = steps(
    0,
    [
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10,
        11, 12, 13, 14, 15, 16,
    ],
);
const MATCHES: [(u32, u8); 53] = steps(
    3,
    [
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
    ],
);

/// Each step starts where the one before it ends.
const fn steps<const N: usize>(first: u32, bits: [u8; N]) -> [(u32, u8); N] {
    let mut all = [(0, 0); N];
    let (mut at, mut base) = (0, first);
    while at < N {
        all[at] = (base, bits[at]);
        base += 1 << bits[at];
        at += 1;
    }
    all
}
