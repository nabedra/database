//! `cluster/machines.json`: the machines of a database with their public keys, and the hashes of
//! the tokens that let another one join. It alone decides who belongs to the database. A change
//! is written only if nobody changed the file since it was read.
use super::{Failure, Outcome, hex, identity::PublicKey, unhex};
use crate::storage::{ObjectKey, RuntimeStore, Storage, StorageError, WriteCondition};
use nabedra_rt::{ids, time};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, time::Duration};
use tokio::time::Instant;
use uuid::Uuid;

const MAX_BYTES: usize = 1 << 20;
const MAX_MACHINES: usize = 1_024;
/// A token that no longer works is kept this long, so the answer can say why.
const KEEP_INVITE_MS: u64 = 24 * 60 * 60 * 1_000;
const ATTEMPTS: u32 = 40;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Members {
    version: u32,
    pub(crate) database: Uuid,
    pub(crate) revision: u64,
    /// Tells a writer whose answer got lost whether its change is the one in the file.
    change: Uuid,
    pub(crate) machines: Vec<Machine>,
    pub(crate) invites: Vec<Invite>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Machine {
    pub(crate) id: Uuid,
    key: String,
    pub(crate) address: SocketAddr,
    pub(crate) version: String,
    pub(crate) threads: u64,
    pub(crate) memory_bytes: u64,
    pub(crate) joined_at_ms: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Invite {
    token_sha256: String,
    pub(crate) until_ms: u64,
    pub(crate) reusable: bool,
    revoked: bool,
    used_by: Option<Uuid>,
}

impl Machine {
    pub(crate) fn new(
        id: Uuid,
        key: &PublicKey,
        address: SocketAddr,
        resources: crate::config::WorkerResources,
    ) -> Self {
        Self {
            id,
            key: hex(key),
            address,
            version: env!("CARGO_PKG_VERSION").into(),
            threads: resources.max_threads,
            memory_bytes: resources.memory_limit_bytes,
            joined_at_ms: time::unix_ms(),
        }
    }

    pub(crate) fn key(&self) -> Option<PublicKey> {
        unhex(&self.key)?.try_into().ok()
    }

    /// Whether nothing but the time of joining differs.
    pub(crate) fn same(&self, other: &Self) -> bool {
        self.id == other.id
            && self.address == other.address
            && self.version == other.version
            && self.threads == other.threads
            && self.memory_bytes == other.memory_bytes
    }
}

impl Invite {
    pub(crate) fn new(token_sha256: String, until_ms: u64, reusable: bool) -> Self {
        Self {
            token_sha256,
            until_ms,
            reusable,
            revoked: false,
            used_by: None,
        }
    }

    /// The name a person uses for it.
    pub(crate) fn name(&self) -> &str {
        &self.token_sha256[..8]
    }
}

const NEW_TOKEN: &str = "Make a new one with nabedra database invite on a machine of the database.";

impl Members {
    pub(crate) fn new(database: Uuid, first: Machine) -> Self {
        Self {
            version: 1,
            database,
            revision: 1,
            change: ids::uuid_v4(),
            machines: vec![first],
            invites: Vec::new(),
        }
    }

    pub(crate) fn machine(&self, id: Uuid) -> Option<&Machine> {
        self.machines.iter().find(|machine| machine.id == id)
    }

    /// Whether the token lets `machine` in, and if not, why.
    pub(crate) fn check_token(&self, token_sha256: &str, machine: Uuid) -> Outcome<()> {
        let refuse = |why: &str| Err(Failure(format!("{why} {NEW_TOKEN}")));
        let Some(invite) = self
            .invites
            .iter()
            .find(|invite| invite.token_sha256 == token_sha256)
        else {
            return refuse("The database does not know this token.");
        };
        // The answer to the first try may have been lost.
        if invite.used_by == Some(machine) && self.machine(machine).is_some() {
            return Ok(());
        }
        if invite.revoked {
            return refuse("This token was revoked.");
        }
        if invite.used_by.is_some() && !invite.reusable {
            return refuse("This token was already used, and it works for one machine only.");
        }
        if time::unix_ms() >= invite.until_ms {
            return refuse("This token has expired.");
        }
        Ok(())
    }

    /// Lets `machine` in with the token and uses the token up.
    pub(crate) fn admit(&mut self, token_sha256: &str, machine: Machine) -> Outcome<()> {
        self.check_token(token_sha256, machine.id)?;
        for invite in &mut self.invites {
            if invite.token_sha256 == token_sha256 {
                invite.used_by = Some(machine.id);
            }
        }
        self.put(machine)
    }

    /// Adds a machine, or replaces what is known about it.
    pub(crate) fn put(&mut self, machine: Machine) -> Outcome<()> {
        if let Some(other) = self
            .machines
            .iter()
            .find(|other| other.address == machine.address && other.id != machine.id)
        {
            return Err(Failure(format!(
                "The database already has a machine at {}. If that machine is gone, take it out \
                 first: nabedra database leave --machine {}",
                other.address, other.id
            )));
        }
        self.machines.retain(|other| other.id != machine.id);
        if self.machines.len() == MAX_MACHINES {
            return Err(Failure(format!(
                "The database already has {MAX_MACHINES} machines, the most it can have."
            )));
        }
        self.machines.push(machine);
        Ok(())
    }

    pub(crate) fn invite(&mut self, invite: Invite) -> Outcome<()> {
        let now = time::unix_ms();
        self.invites.retain(|old| {
            old.until_ms.saturating_add(KEEP_INVITE_MS) > now
                && old.token_sha256 != invite.token_sha256
        });
        if self.invites.len() == MAX_MACHINES {
            return Err(Failure::new(
                "There are too many open tokens. Revoke some, or use one with --reusable.",
            ));
        }
        self.invites.push(invite);
        Ok(())
    }

    pub(crate) fn revoke(&mut self, name: &str) -> Outcome<()> {
        let invite = self
            .invites
            .iter_mut()
            .find(|invite| invite.name() == name)
            .ok_or_else(|| {
                Failure(format!(
                    "There is no token {name}. nabedra database invite printed its name next to \
                     the two lines."
                ))
            })?;
        invite.revoked = true;
        Ok(())
    }

    fn decode(bytes: &[u8]) -> Outcome<Self> {
        serde_json::from_slice::<Self>(bytes)
            .ok()
            .filter(|members| {
                members.version == 1
                    && members.machines.iter().all(|m| {
                        m.key()
                            .is_some_and(|key| super::identity::id_of(&key) == m.id)
                    })
                    && members.invites.iter().all(|i| i.token_sha256.len() == 64)
            })
            .ok_or_else(|| {
                Failure::new(
                    "The bucket's list of machines (cluster/machines.json) is damaged or from \
                     another version of Nabedra.",
                )
            })
    }
}

/// The list and the tag that a change of it has to name.
pub(crate) async fn load(
    storage: &Storage<RuntimeStore>,
) -> Result<Option<(Members, String)>, Failure> {
    match storage.read(&ObjectKey::machines(), MAX_BYTES).await {
        Ok(object) => Ok(Some((Members::decode(&object.bytes)?, object.etag))),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(Failure(format!(
            "Cannot read the list of machines in the bucket ({error})."
        ))),
    }
}

/// Writes the list of a database that has none. The answer is the list that is there now, which
/// may be another machine's.
pub(crate) async fn create(storage: &Storage<RuntimeStore>, members: Members) -> Outcome<Members> {
    let bytes = serde_json::to_vec(&members).map_err(|_| Failure::new("Invalid machine."))?;
    match storage
        .put(&ObjectKey::machines(), bytes, WriteCondition::Create)
        .await
    {
        Ok(_) => Ok(members),
        Err(StorageError::Conflict | StorageError::Ambiguous) => load(storage)
            .await?
            .map(|(members, _)| members)
            .ok_or_else(|| Failure::new("Cannot write the list of machines to the bucket.")),
        Err(error) => Err(Failure(format!(
            "Cannot write the list of machines to the bucket ({error})."
        ))),
    }
}

/// Reads the list, edits it and writes it, again from the start whenever another machine was
/// faster. `edit` must be able to see its own change and leave it alone.
pub(crate) async fn change(
    storage: &Storage<RuntimeStore>,
    deadline: Instant,
    mut edit: impl FnMut(&mut Members) -> Outcome<()>,
) -> Outcome<Members> {
    for attempt in 0..ATTEMPTS {
        let (mut members, etag) = load(storage)
            .await?
            .ok_or_else(|| Failure::new("This database has no machines yet. Start it first."))?;
        edit(&mut members)?;
        members.revision += 1;
        members.change = ids::uuid_v4();
        let bytes = serde_json::to_vec(&members).map_err(|_| Failure::new("Invalid machine."))?;
        match storage
            .put(&ObjectKey::machines(), bytes, WriteCondition::Match(&etag))
            .await
        {
            Ok(_) => return Ok(members),
            Err(StorageError::Conflict) => {}
            Err(StorageError::Ambiguous) => {
                if let Some((now, _)) = load(storage).await?
                    && now.change == members.change
                {
                    return Ok(members);
                }
            }
            Err(error) => {
                return Err(Failure(format!(
                    "Cannot write the list of machines to the bucket ({error})."
                )));
            }
        }
        let wait = 10 + ids::random_u64() % (20 * u64::from(attempt + 1));
        if time::now() + Duration::from_millis(wait) >= deadline {
            break;
        }
        time::sleep(Duration::from_millis(wait)).await;
    }
    Err(Failure::new(
        "Other machines kept changing the list of machines at the same time. Try again.",
    ))
}
