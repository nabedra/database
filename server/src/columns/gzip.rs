//! Reads gzip, which RFC 1951 and RFC 1952 describe: pages of Parquet files, and whole CSV and JSON
//! files. A file can have several members, one after the other.
use super::unpack::{Unpack, damaged, eof};
use std::io::{BufRead, Result};

/// A copy reaches back this far at most.
pub(super) const WINDOW: usize = 32 << 10;
/// The longest copy.
const LONGEST: usize = 258;

pub(super) struct Gzip<R> {
    bits: Bits<R>,
    state: State,
    literals: Codes<10>,
    distances: Codes<9>,
    /// Bytes of this member, and their checksum up to `summed` of the output.
    member: Member,
    /// Whether the block is the last one of its member.
    last: bool,
}

struct Member {
    hash: crc32fast::Hasher,
    /// Where the bytes start that aren't in the hash yet.
    from: usize,
    length: u32,
}

#[derive(Clone, Copy)]
enum State {
    /// Before a member. The first one has to be there.
    Header {
        first: bool,
    },
    Block,
    Stored(usize),
    Coded,
    Trailer,
    End,
}

impl<R: BufRead> Gzip<R> {
    pub fn new(input: R) -> Self {
        Self {
            bits: Bits {
                input,
                held: 0,
                count: 0,
            },
            state: State::Header { first: true },
            literals: Codes::default(),
            distances: Codes::default(),
            member: Member {
                hash: crc32fast::Hasher::new(),
                from: 0,
                length: 0,
            },
            last: false,
        }
    }

    /// Whether there is another member.
    fn header(&mut self, first: bool) -> Result<bool> {
        let bits = &mut self.bits;
        if !first {
            // Tapes and some tools fill the end with zeros.
            loop {
                match bits.next_byte()? {
                    None => return Ok(false),
                    Some(0) => {}
                    Some(0x1f) => break,
                    Some(_) => return Err(damaged()),
                }
            }
        } else if bits.byte()? != 0x1f {
            return Err(damaged());
        }
        if bits.byte()? != 0x8b || bits.byte()? != 8 {
            return Err(damaged());
        }
        let flags = bits.byte()?;
        if flags & 0xe0 != 0 {
            return Err(damaged());
        }
        for _ in 0..6 {
            bits.byte()?;
        }
        if flags & 4 != 0 {
            let length = u16::from_le_bytes([bits.byte()?, bits.byte()?]);
            for _ in 0..length {
                bits.byte()?;
            }
        }
        // The name of the file and a comment.
        for flag in [8, 16] {
            while flags & flag != 0 && bits.byte()? != 0 {}
        }
        if flags & 2 != 0 {
            bits.byte()?;
            bits.byte()?;
        }
        Ok(true)
    }

    fn block(&mut self) -> Result<State> {
        let bits = &mut self.bits;
        self.last = bits.take(1)? == 1;
        match bits.take(2)? {
            0 => {
                bits.align();
                let length = bits.take(16)?;
                if bits.take(16)? != !length & 0xffff {
                    return Err(damaged());
                }
                Ok(State::Stored(length as usize))
            }
            1 => {
                let mut lengths = [8; 288];
                lengths[144..256].fill(9);
                lengths[256..280].fill(7);
                self.literals.set(&lengths)?;
                self.distances.set(&[5; 32])?;
                Ok(State::Coded)
            }
            2 => {
                self.tables()?;
                Ok(State::Coded)
            }
            _ => Err(damaged()),
        }
    }

    fn tables(&mut self) -> Result<()> {
        const ORDER: [usize; 19] = [
            16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
        ];
        let bits = &mut self.bits;
        let literals = bits.take(5)? as usize + 257;
        let distances = bits.take(5)? as usize + 1;
        let count = bits.take(4)? as usize + 4;
        if literals > 286 || distances > 30 {
            return Err(damaged());
        }
        let mut lengths = [0u8; 19];
        for at in &ORDER[..count] {
            lengths[*at] = bits.take(3)? as u8;
        }
        let codes = &mut self.literals;
        codes.set(&lengths)?;
        let mut lengths = [0u8; 286 + 30];
        let all = literals + distances;
        let mut at = 0;
        while at < all {
            let symbol = codes.read(bits)?;
            let (value, times) = match symbol {
                ..16 => (symbol as u8, 1),
                16 if at == 0 => return Err(damaged()),
                16 => (lengths[at - 1], 3 + bits.take(2)?),
                17 => (0, 3 + bits.take(3)?),
                _ => (0, 11 + bits.take(7)?),
            };
            let run = lengths[..all].get_mut(at..at + times as usize);
            run.ok_or_else(damaged)?.fill(value);
            at += times as usize;
        }
        // A block that never ends is damaged.
        if lengths[256] == 0 {
            return Err(damaged());
        }
        self.literals.set(&lengths[..literals])?;
        self.distances.set(&lengths[literals..all])
    }

    fn coded(&mut self, out: &mut Vec<u8>, soft: usize, hard: usize) -> Result<bool> {
        const LENGTHS: [(u16, u8); 29] = {
            let mut all = [(0, 0); 29];
            let (mut at, mut base) = (0, 3);
            while at < 28 {
                let extra = if at < 8 { 0 } else { (at / 4 - 1) as u8 };
                all[at] = (base, extra);
                base += 1 << extra;
                at += 1;
            }
            all[28] = (258, 0);
            all
        };
        const DISTANCES: [(u16, u8); 30] = {
            let mut all = [(0, 0); 30];
            let (mut at, mut base) = (0, 1u32);
            while at < 30 {
                let extra = if at < 4 { 0 } else { (at / 2 - 1) as u8 };
                all[at] = (base as u16, extra);
                base += 1 << extra;
                at += 1;
            }
            all
        };
        let bits = &mut self.bits;
        while out.len() < soft {
            let symbol = usize::from(self.literals.read(bits)?);
            if symbol < 256 {
                if out.len() == hard {
                    return Err(damaged());
                }
                out.push(symbol as u8);
                continue;
            }
            if symbol == 256 {
                return Ok(true);
            }
            let (base, extra) = *LENGTHS.get(symbol - 257).ok_or_else(damaged)?;
            let length = usize::from(base) + bits.take(extra.into())? as usize;
            let symbol = usize::from(self.distances.read(bits)?);
            let (base, extra) = *DISTANCES.get(symbol).ok_or_else(damaged)?;
            let distance = usize::from(base) + bits.take(extra.into())? as usize;
            if length > hard - out.len() {
                return Err(damaged());
            }
            super::unpack::copy(out, distance, length).ok_or_else(damaged)?;
        }
        Ok(false)
    }

    fn sum(&mut self, out: &[u8]) {
        let new = &out[self.member.from..];
        self.member.hash.update(new);
        self.member.length = self.member.length.wrapping_add(new.len() as u32);
        self.member.from = out.len();
    }
}

impl<R: BufRead> Unpack for Gzip<R> {
    fn window(&self) -> usize {
        WINDOW
    }

    fn unpack(&mut self, out: &mut Vec<u8>, soft: usize, hard: usize) -> Result<bool> {
        // What was there is in the hash already.
        self.member.from = out.len();
        if hard == usize::MAX {
            out.try_reserve(soft.saturating_sub(out.len()) + LONGEST)?;
        }
        loop {
            if out.len() >= soft {
                self.sum(out);
                return Ok(false);
            }
            self.state = match self.state {
                State::Header { first } => match self.header(first)? {
                    true => {
                        self.member.hash = crc32fast::Hasher::new();
                        self.member.length = 0;
                        State::Block
                    }
                    false => State::End,
                },
                State::Block => self.block()?,
                State::Stored(0) => self.after(),
                State::Stored(left) => {
                    let want = left.min(soft - out.len());
                    if want > hard - out.len() {
                        return Err(damaged());
                    }
                    State::Stored(left - self.bits.copy(out, want)?)
                }
                State::Coded => match self.coded(out, soft, hard)? {
                    true => self.after(),
                    false => State::Coded,
                },
                State::Trailer => {
                    self.sum(out);
                    self.bits.align();
                    let hash = std::mem::take(&mut self.member.hash).finalize();
                    let found = self.bits.take(16)? | self.bits.take(16)? << 16;
                    let length = self.bits.take(16)? | self.bits.take(16)? << 16;
                    if found != hash || length != self.member.length {
                        return Err(damaged());
                    }
                    State::Header { first: false }
                }
                State::End => return Ok(true),
            };
        }
    }
}

impl<R> Gzip<R> {
    fn after(&self) -> State {
        if self.last {
            State::Trailer
        } else {
            State::Block
        }
    }
}

/// Bits of the input, the lowest of each byte first.
struct Bits<R> {
    input: R,
    held: u64,
    count: u32,
}

impl<R: BufRead> Bits<R> {
    /// Gets at least 32 bits, or all that are left.
    #[inline]
    fn fill(&mut self) -> Result<()> {
        if self.count >= 32 {
            return Ok(());
        }
        let input = self.input.fill_buf()?;
        if let Some(four) = input.first_chunk::<4>() {
            self.held |= u64::from(u32::from_le_bytes(*four)) << self.count;
            self.count += 32;
            self.input.consume(4);
            return Ok(());
        }
        while self.count < 32 {
            let Some(byte) = self.input.fill_buf()?.first().copied() else {
                return Ok(());
            };
            self.input.consume(1);
            self.held |= u64::from(byte) << self.count;
            self.count += 8;
        }
        Ok(())
    }

    #[inline]
    fn skip(&mut self, count: u32) -> Result<()> {
        if count > self.count {
            return Err(eof());
        }
        self.held >>= count;
        self.count -= count;
        Ok(())
    }

    /// At most 16 bits.
    #[inline]
    fn take(&mut self, count: u32) -> Result<u32> {
        self.fill()?;
        let value = self.held as u32 & ((1 << count) - 1);
        self.skip(count)?;
        Ok(value)
    }

    fn align(&mut self) {
        let part = self.count % 8;
        self.held >>= part;
        self.count -= part;
    }

    fn byte(&mut self) -> Result<u8> {
        self.next_byte()?.ok_or_else(eof)
    }

    fn next_byte(&mut self) -> Result<Option<u8>> {
        self.align();
        self.fill()?;
        if self.count == 0 {
            return Ok(None);
        }
        let byte = self.held as u8;
        self.skip(8)?;
        Ok(Some(byte))
    }

    /// Whole bytes, as many as there are at once and `want` at most.
    fn copy(&mut self, out: &mut Vec<u8>, want: usize) -> Result<usize> {
        if self.count != 0 {
            out.push(self.byte()?);
            return Ok(1);
        }
        let input = self.input.fill_buf()?;
        let count = want.min(input.len());
        if count == 0 {
            return Err(eof());
        }
        out.try_reserve(count)?;
        out.extend_from_slice(&input[..count]);
        self.input.consume(count);
        Ok(count)
    }
}

/// The symbols of a Huffman code. Codes of up to `FAST` bits are looked up at once, longer ones bit by
/// bit.
struct Codes<const FAST: usize> {
    /// The symbol times 16, and how many bits it takes. Zero for longer codes.
    fast: Vec<u16>,
    /// How many codes there are of each length.
    counts: [u16; 16],
    symbols: [u16; 288],
}

impl<const FAST: usize> Default for Codes<FAST> {
    fn default() -> Self {
        Self {
            fast: vec![0; 1 << FAST],
            counts: [0; 16],
            symbols: [0; 288],
        }
    }
}

impl<const FAST: usize> Codes<FAST> {
    fn set(&mut self, lengths: &[u8]) -> Result<()> {
        self.counts = [0; 16];
        for length in lengths {
            self.counts[usize::from(*length)] += 1;
        }
        let used = lengths.len() - usize::from(self.counts[0]);
        self.counts[0] = 0;
        let mut left = 1i32;
        for count in &self.counts[1..] {
            left = left * 2 - i32::from(*count);
            if left < 0 {
                return Err(damaged());
            }
        }
        // Only a code with one symbol, or none, may leave some unused.
        if left > 0 && used > 1 {
            return Err(damaged());
        }
        let mut starts = [0u16; 16];
        let mut codes = [0u16; 16];
        for length in 1..15 {
            starts[length + 1] = starts[length] + self.counts[length];
            codes[length + 1] = (codes[length] + self.counts[length]) << 1;
        }
        self.fast.fill(0);
        for (symbol, length) in lengths.iter().enumerate() {
            let length = usize::from(*length);
            if length == 0 {
                continue;
            }
            self.symbols[usize::from(starts[length])] = symbol as u16;
            starts[length] += 1;
            let code = codes[length];
            codes[length] += 1;
            if length <= FAST {
                // The first bit of a code is the lowest one that is read.
                let first = usize::from(code.reverse_bits() >> (16 - length));
                for at in (first..1 << FAST).step_by(1 << length) {
                    self.fast[at] = (symbol as u16) << 4 | length as u16;
                }
            }
        }
        Ok(())
    }

    #[inline]
    fn read<R: BufRead>(&self, bits: &mut Bits<R>) -> Result<u16> {
        bits.fill()?;
        let found = self.fast[bits.held as usize & ((1 << FAST) - 1)];
        if found != 0 {
            bits.skip(u32::from(found & 15))?;
            return Ok(found >> 4);
        }
        let (mut code, mut first, mut index) = (0i32, 0i32, 0i32);
        for length in 1..16 {
            code |= (bits.held >> (length - 1)) as i32 & 1;
            let count = i32::from(self.counts[length]);
            if code - count < first {
                bits.skip(length as u32)?;
                return Ok(self.symbols[(index + code - first) as usize]);
            }
            index += count;
            first = (first + count) << 1;
            code <<= 1;
        }
        Err(damaged())
    }
}
