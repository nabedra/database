//! What one machine gives another so it may join: a secret, the fingerprint of the key of the
//! machine that made it, and where that machine answers. It never holds bucket credentials. The
//! bucket has only the hash of the secret.
use super::{Failure, Outcome, hex, identity::PublicKey, unhex};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;

const PREFIX: &str = "nabedra-join-";
const CHECK: usize = 4;

pub(crate) struct Token {
    pub(crate) secret: [u8; 32],
    pub(crate) fingerprint: [u8; 32],
    pub(crate) address: SocketAddr,
}

pub(crate) fn fingerprint(key: &PublicKey) -> [u8; 32] {
    Sha256::digest(key).into()
}

/// What the bucket keeps of a token.
pub(crate) fn hash(secret: &[u8; 32]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"nabedra join token v1\0");
    hash.update(secret);
    hex(&hash.finalize())
}

impl Token {
    pub(crate) fn new(key: &PublicKey, address: SocketAddr) -> Outcome<Self> {
        let mut secret = [0; 32];
        SystemRandom::new()
            .fill(&mut secret)
            .map_err(|_| Failure::new("This machine has no source of randomness for a token."))?;
        Ok(Self {
            secret,
            fingerprint: fingerprint(key),
            address,
        })
    }

    pub(crate) fn encode(&self) -> String {
        let mut bytes = [self.secret, self.fingerprint].concat();
        bytes.extend(self.address.to_string().bytes());
        let check = Sha256::digest(&bytes);
        bytes.extend(&check[..CHECK]);
        format!("{PREFIX}{}", hex(&bytes))
    }

    pub(crate) fn decode(text: &str) -> Outcome<Self> {
        let parse = || {
            let bytes = unhex(text.trim().strip_prefix(PREFIX)?)?;
            let (body, check) = bytes.split_at_checked(bytes.len().checked_sub(CHECK)?)?;
            if Sha256::digest(body)[..CHECK] != *check {
                return None;
            }
            let (secret, rest) = body.split_first_chunk()?;
            let (fingerprint, address) = rest.split_first_chunk()?;
            Some(Self {
                secret: *secret,
                fingerprint: *fingerprint,
                address: std::str::from_utf8(address).ok()?.parse().ok()?,
            })
        };
        parse().ok_or_else(|| {
            Failure::new(
                "This is not a token as nabedra database invite prints it: it was changed or cut \
                 off. Copy the whole line again, or make a new token with nabedra database invite.",
            )
        })
    }
}
