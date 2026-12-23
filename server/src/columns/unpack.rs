//! What the decoders of compressed data share: whole pages of a known size, and files that are read
//! piece by piece with only the window of the compression in memory.
use super::{gzip::Gzip, zstd::Zstd};
use std::io::{BufRead, Error, ErrorKind, Read, Result};

/// A decoder that adds to `out`, whose last bytes are its window.
pub(super) trait Unpack {
    /// How many of the last bytes have to stay in `out`.
    fn window(&self) -> usize;
    /// Goes on until there are `soft` bytes, which it can pass by one step, and never makes more than
    /// `hard`. True at the end of the input.
    fn unpack(&mut self, out: &mut Vec<u8>, soft: usize, hard: usize) -> Result<bool>;
}

pub(super) fn damaged() -> Error {
    ErrorKind::InvalidData.into()
}

/// The input ended too early.
pub(super) fn eof() -> Error {
    ErrorKind::UnexpectedEof.into()
}

/// Repeats bytes from `distance` before the end, also those that it adds itself.
#[inline]
pub(super) fn copy(out: &mut Vec<u8>, distance: usize, length: usize) -> Option<()> {
    let start = out.len().checked_sub(distance).filter(|_| distance != 0)?;
    let mut left = length;
    while left != 0 {
        let piece = left.min(out.len() - start);
        out.extend_from_within(start..start + piece);
        left -= piece;
    }
    Some(())
}

/// None when the input is damaged or doesn't hold `expected` bytes. It never holds more memory than that,
/// a little room and the tables of the decoder.
fn whole(mut decoder: impl Unpack, expected: usize) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    out.try_reserve_exact(expected + super::zstd::ROOM).ok()?;
    let ended = decoder.unpack(&mut out, usize::MAX, expected).ok()?;
    (ended && out.len() == expected).then_some(out)
}

pub fn snappy(input: &[u8], expected: usize) -> Option<Vec<u8>> {
    super::snappy::decompress(input, expected)
}

pub fn gzip(input: &[u8], expected: usize) -> Option<Vec<u8>> {
    whole(Gzip::new(input), expected)
}

pub fn zstd(input: &[u8], expected: usize) -> Option<Vec<u8>> {
    whole(Zstd::new(input), expected)
}

/// The most memory that reading a compressed file takes.
pub const STREAM_BYTES: usize = 2 * super::zstd::MAX_WINDOW + 4 * PIECE;
/// What is made at once.
const PIECE: usize = 128 << 10;

/// A compressed file as the bytes that it had before.
struct Stream<D> {
    decoder: D,
    out: Vec<u8>,
    /// Up to where `out` was read.
    at: usize,
    ended: bool,
}

impl<D: Unpack> Read for Stream<D> {
    fn read(&mut self, into: &mut [u8]) -> Result<usize> {
        while self.at == self.out.len() && !self.ended && !into.is_empty() {
            let window = self.decoder.window();
            // Moved now and then, and not for every piece.
            if self.out.len() > 2 * window.max(PIECE) {
                let old = self.out.len() - window;
                self.out.drain(..old);
                self.at -= old;
            }
            let most = 2 * window.max(PIECE) + 3 * PIECE;
            if self.out.capacity() - self.out.len() < 2 * PIECE {
                let more = self.out.len().max(2 * PIECE);
                self.out
                    .try_reserve_exact(more.min(most - self.out.len()))?;
            }
            let soft = self.out.len() + PIECE;
            self.ended = self.decoder.unpack(&mut self.out, soft, usize::MAX)?;
        }
        let count = into.len().min(self.out.len() - self.at);
        into[..count].copy_from_slice(&self.out[self.at..self.at + count]);
        self.at += count;
        Ok(count)
    }
}

fn stream<'a>(decoder: impl Unpack + Send + 'a) -> Box<dyn Read + Send + 'a> {
    Box::new(Stream {
        decoder,
        out: Vec::new(),
        at: 0,
        ended: false,
    })
}

pub fn gzip_stream<'a>(input: impl BufRead + Send + 'a) -> Box<dyn Read + Send + 'a> {
    stream(Gzip::new(input))
}

pub fn zstd_stream<'a>(input: impl BufRead + Send + 'a) -> Box<dyn Read + Send + 'a> {
    stream(Zstd::new(input))
}
