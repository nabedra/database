//! Which machines of a database answer, told by the machines themselves.
//!
//! [`Swim`] is the protocol without input or output: `step(now, input) -> Vec<Output>`, the same
//! result for the same seed. [`Gossip`] owns the UDP socket, signs every packet with the
//! machine's key and feeds the core.
//!
//! The bucket holds the list of members with their addresses and public keys, and gossip never
//! adds to it or removes from it: a packet from a machine that is not on the list only makes this
//! machine read the list again.
//! What gossip says is advice about where to offer work, and nothing may be decided on it.
//!
//! # The protocol
//!
//! - **Probing.** Twice a second a machine pings the next member of a shuffled round. Without an
//!   answer after the probe timeout it pings once more and asks another machine to ping for it.
//! - **Suspicion is local.** A probe that nobody answered makes the member suspect here only. It
//!   is probed again every period, and any answer clears it. Without one for the suspicion window
//!   it is dead, and that is told on. A machine that hears nobody at all waits a second window,
//!   since it may be the one that is cut off.
//! - **Incarnations.** `alive` at a higher incarnation overrides anything. `dead` and `left` at
//!   the same or a higher incarnation override `alive`. A machine that hears it is dead raises
//!   its incarnation above the claim and tells that on. Everyone starts at zero, so a machine
//!   that restarted learns from the first answer that it was dead.
//! - **Telling on.** Every message carries claims, the least told first, each a bounded number of
//!   times. Two machines also compare the members they hold for dead every few periods, and at
//!   once after a freeze, which repairs whatever the losses kept from one of them.
//! - **The list.** Every message carries the revision of the sender's list. A machine that hears
//!   of a newer one asks for a refresh from the bucket.
//! - **Cost.** A machine sends at most [`MESSAGES_PER_SECOND`], whatever the number of members.

mod core;
mod gossip;
mod wire;

pub use core::{
    Body, Claim, Config, Input, Liveness, MAX_CLAIMS, MESSAGES_PER_SECOND, Message, Output, Swim,
};
pub use gossip::{Gossip, Member, Sender, answer, reaches};
pub use wire::{MAX_PACKET, decode, encode};
