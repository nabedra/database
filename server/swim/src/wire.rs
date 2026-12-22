//! One message in one packet: `signature (64) | version | sent_at | message`. The signature covers
//! the database's id too, so a packet of one database means nothing to another. A claim names its
//! member by the first six bytes of the id, which are bytes of a hash, so a packet has room for
//! more than a hundred claims.
use crate::{Body, Claim, Liveness, MAX_CLAIMS, Message};
use ring::signature::{ED25519, Ed25519KeyPair, UnparsedPublicKey};
use std::collections::BTreeMap;
use uuid::Uuid;

/// The largest packet, which passes any network without being split.
pub const MAX_PACKET: usize = 1_200;
const SIGNATURE: usize = 64;
const PREFIX: usize = 6;
const VERSION: u8 = 1;
const DOMAIN: &[u8] = b"nabedra swim packet v1";
/// A packet that is older or newer than this was recorded and sent again.
const FRESH_MS: u64 = 60_000;

/// `now` is the wall clock in milliseconds.
pub fn encode(database: Uuid, key: &Ed25519KeyPair, now: u64, message: &Message) -> Vec<u8> {
    let mut packet = vec![0; SIGNATURE];
    packet.push(VERSION);
    packet.extend(now.to_be_bytes());
    packet.extend(message.from.id.into_bytes());
    state(&mut packet, &message.from);
    packet.extend(message.revision.to_be_bytes());
    let (kind, seq, ids): (u8, Option<u64>, [Option<Uuid>; 2]) = match message.body {
        Body::Ping { seq } => (0, Some(seq), [None, None]),
        Body::Ack { seq } => (1, Some(seq), [None, None]),
        Body::PingFor { seq, target } => (2, Some(seq), [Some(target), None]),
        Body::Compare { after } => (3, None, [Some(after), None]),
        Body::Compared { after, until } => (4, None, [Some(after), Some(until)]),
    };
    packet.push(kind);
    packet.extend(seq.iter().flat_map(|seq| seq.to_be_bytes()));
    packet.extend(ids.iter().flatten().flat_map(|id| id.into_bytes()));
    for item in message.claims.iter().take(MAX_CLAIMS) {
        let start = packet.len();
        packet.extend(&item.id.as_bytes()[..PREFIX]);
        state(&mut packet, item);
        if packet.len() > MAX_PACKET {
            packet.truncate(start);
            break;
        }
    }
    let signature = key.sign(&signed(database, &packet[SIGNATURE..]));
    packet[..SIGNATURE].copy_from_slice(signature.as_ref());
    packet
}

/// Who a packet says it is from, before anything is checked.
pub(crate) fn sender(packet: &[u8]) -> Option<Uuid> {
    let mut rest = Reader(packet.get(SIGNATURE..)?);
    rest.take::<1>().filter(|version| *version == [VERSION])?;
    rest.u64()?;
    rest.id()
}

/// The message, if it is recent and was signed with the key that `members` has for its sender.
/// Claims about machines that are not in `members` are left out.
pub fn decode(
    database: Uuid,
    now: u64,
    packet: &[u8],
    members: &BTreeMap<Uuid, [u8; 32]>,
) -> Option<Message> {
    if packet.len() > MAX_PACKET {
        return None;
    }
    let (signature, payload) = packet.split_at_checked(SIGNATURE)?;
    let mut rest = Reader(payload);
    if rest.take::<1>()? != [VERSION] || rest.u64()?.abs_diff(now) > FRESH_MS {
        return None;
    }
    let sender = rest.id()?;
    let from = rest.state(sender)?;
    UnparsedPublicKey::new(&ED25519, members.get(&sender)?)
        .verify(&signed(database, payload), signature)
        .ok()?;
    let revision = rest.u64()?;
    let body = match rest.take::<1>()? {
        [0] => Body::Ping { seq: rest.u64()? },
        [1] => Body::Ack { seq: rest.u64()? },
        [2] => Body::PingFor {
            seq: rest.u64()?,
            target: rest.id()?,
        },
        [3] => Body::Compare { after: rest.id()? },
        [4] => Body::Compared {
            after: rest.id()?,
            until: rest.id()?,
        },
        _ => return None,
    };
    let mut claims = Vec::new();
    while !rest.0.is_empty() {
        let prefix = rest.take::<PREFIX>()?;
        let claim = rest.state(Uuid::nil())?;
        let mut first = [0; 16];
        first[..PREFIX].copy_from_slice(&prefix);
        let mut named = members
            .range(Uuid::from_bytes(first)..)
            .map(|(id, _)| *id)
            .take_while(|id| id.as_bytes().starts_with(&prefix));
        if let (Some(id), None) = (named.next(), named.next()) {
            claims.push(Claim { id, ..claim });
        }
    }
    (claims.len() <= MAX_CLAIMS).then_some(Message {
        from,
        revision,
        body,
        claims,
    })
}

fn signed(database: Uuid, payload: &[u8]) -> Vec<u8> {
    [DOMAIN, database.as_bytes(), payload].concat()
}

/// The liveness in the lowest two bits and the incarnation above them, seven bits in a byte.
fn state(packet: &mut Vec<u8>, claim: &Claim) {
    let liveness = match claim.liveness {
        Liveness::Alive => 0,
        Liveness::Suspect => 1,
        Liveness::Dead => 2,
        Liveness::Left => 3,
    };
    let mut rest = claim.incarnation << 2 | liveness;
    while rest >= 0x80 {
        packet.push(rest as u8 | 0x80);
        rest >>= 7;
    }
    packet.push(rest as u8);
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }
    fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_be_bytes)
    }
    fn id(&mut self) -> Option<Uuid> {
        self.take().map(Uuid::from_bytes)
    }
    fn state(&mut self, id: Uuid) -> Option<Claim> {
        let mut value = 0_u64;
        for shift in (0..u64::BITS).step_by(7) {
            let [byte] = self.take()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(Claim {
                    id,
                    incarnation: value >> 2,
                    liveness: match value & 3 {
                        0 => Liveness::Alive,
                        1 => Liveness::Suspect,
                        2 => Liveness::Dead,
                        _ => Liveness::Left,
                    },
                });
            }
        }
        None
    }
}
