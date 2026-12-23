//! The Ed25519 key a machine makes at its first start. The machine's id is a hash of it, so
//! nobody can take the id of another machine.
use super::{Failure, Outcome};
use ring::{
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair},
};
use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    sign::CertifiedKey,
};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{ErrorKind, Read},
    path::Path,
    sync::Arc,
};
use uuid::Uuid;

pub(crate) type PublicKey = [u8; 32];

pub(crate) struct Identity {
    pub(crate) id: Uuid,
    pub(crate) public: PublicKey,
    pub(crate) key: Arc<Ed25519KeyPair>,
    /// The key as TLS presents it.
    pub(crate) certified: Arc<CertifiedKey>,
    pkcs8: Vec<u8>,
}

pub(crate) fn id_of(key: &PublicKey) -> Uuid {
    let hash = Sha256::digest(key);
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

impl Identity {
    pub(crate) fn new() -> Outcome<Self> {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .map_err(|_| Failure::new("This machine has no source of randomness for its key."))?;
        Self::decode(pkcs8.as_ref().to_vec())
            .ok_or_else(|| Failure::new("The new machine key is not usable."))
    }

    fn decode(pkcs8: Vec<u8>) -> Option<Self> {
        let key = Ed25519KeyPair::from_pkcs8(&pkcs8).ok()?;
        let public: PublicKey = key.public_key().as_ref().try_into().ok()?;
        let signer =
            rustls::crypto::ring::sign::any_eddsa_type(&PrivatePkcs8KeyDer::from(&pkcs8[..]))
                .ok()?;
        let certificate = CertificateDer::from(super::tls::spki(&public));
        Some(Self {
            id: id_of(&public),
            public,
            key: Arc::new(key),
            certified: Arc::new(CertifiedKey::new(vec![certificate], signer)),
            pkcs8,
        })
    }

    /// The key in `path`, or `None` if there is none yet.
    pub(crate) fn read(path: &Path) -> Outcome<Option<Self>> {
        let mut file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(Failure(format!("Cannot read {}: {error}.", path.display())));
            }
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if file
                .metadata()
                .is_ok_and(|meta| meta.permissions().mode() & 0o077 != 0)
            {
                return Err(Failure(format!(
                    "Other users can read the key of this machine. Run: chmod 600 {}",
                    path.display()
                )));
            }
        }
        let mut bytes = Vec::new();
        file.by_ref()
            .take(1_024)
            .read_to_end(&mut bytes)
            .ok()
            .and_then(|_| Self::decode(bytes))
            .map(Some)
            .ok_or_else(|| {
                Failure(format!(
                    "{} is not a machine key. Restore it, or join again with a new token.",
                    path.display()
                ))
            })
    }

    pub(crate) fn write(&self, path: &Path) -> Outcome<()> {
        super::files::write_new(path, &self.pkcs8)
    }
}

/// Held as long as this process is the machine. A second process with the same key would take
/// the first one's work.
pub(crate) fn lock(path: &Path) -> Outcome<File> {
    let file = File::open(path)
        .map_err(|error| Failure(format!("Cannot open {}: {error}.", path.display())))?;
    file.try_lock().map_err(|_| {
        Failure(format!(
            "This machine is already running: another process holds {}.",
            path.display()
        ))
    })?;
    Ok(file)
}
