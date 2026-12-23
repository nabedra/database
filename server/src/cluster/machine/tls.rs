//! TLS 1.3 between machines with raw public keys (RFC 7250): each side shows its key and the
//! other compares it with the list in the bucket. There are no certificates to make or renew.
use super::{
    identity::{Identity, PublicKey},
    token,
};
use rustls::{
    ClientConfig, DigitallySignedStruct, DistinguishedName, Error, ServerConfig, SignatureScheme,
    client::{
        AlwaysResolvesClientRawPublicKeys, Resumption,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{CryptoProvider, verify_tls13_signature_with_raw_key},
    pki_types::{CertificateDer, ServerName, SubjectPublicKeyInfoDer, UnixTime},
    server::{
        AlwaysResolvesServerRawPublicKeys,
        danger::{ClientCertVerified, ClientCertVerifier},
    },
};
use std::sync::{Arc, LazyLock};

/// Whom a connection between machines is for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Service {
    Api,
    Worker,
    /// Joining, and questions about the machine itself.
    Machine,
}

impl Service {
    pub(crate) const ALL: [Self; 3] = [Self::Api, Self::Worker, Self::Machine];

    pub(crate) fn protocol(self) -> &'static [u8] {
        match self {
            Self::Api => b"nabedra-api",
            Self::Worker => b"nabedra-worker",
            Self::Machine => b"nabedra-machine",
        }
    }
}

/// Who has to be on the other side.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Expect {
    Key(PublicKey),
    /// The machine that made a token.
    Fingerprint([u8; 32]),
}

static PROVIDER: LazyLock<Arc<CryptoProvider>> =
    LazyLock::new(|| Arc::new(rustls::crypto::ring::default_provider()));

const SPKI: [u8; 12] = [
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

pub(super) fn spki(key: &PublicKey) -> Vec<u8> {
    [&SPKI[..], key].concat()
}

pub(super) fn key_of(certificate: &CertificateDer<'_>) -> Option<PublicKey> {
    certificate.strip_prefix(&SPKI)?.try_into().ok()
}

pub(super) fn server(identity: &Identity) -> Result<ServerConfig, Error> {
    let mut config = ServerConfig::builder_with_provider(PROVIDER.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(Arc::new(AnyKey))
        .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(
            identity.certified.clone(),
        )));
    config.alpn_protocols = Service::ALL.map(|s| s.protocol().to_vec()).into();
    // Every connection checks the key again, so a machine that was removed gets no further one.
    config.send_tls13_tickets = 0;
    Ok(config)
}

pub(super) fn client(
    identity: &Identity,
    service: Service,
    expect: Expect,
) -> Result<ClientConfig, Error> {
    let mut config = ClientConfig::builder_with_provider(PROVIDER.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(expect))
        .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(
            identity.certified.clone(),
        )));
    config.alpn_protocols = vec![service.protocol().to_vec()];
    config.resumption = Resumption::disabled();
    Ok(config)
}

fn signed(
    message: &[u8],
    key: &CertificateDer<'_>,
    signature: &DigitallySignedStruct,
) -> Result<HandshakeSignatureValid, Error> {
    verify_tls13_signature_with_raw_key(
        message,
        &SubjectPublicKeyInfoDer::from(key.as_ref()),
        signature,
        &PROVIDER.signature_verification_algorithms,
    )
}

fn no_tls12() -> Error {
    Error::General("machines speak TLS 1.3 only".into())
}

impl ServerCertVerifier for Expect {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        // The negative control of the join journey: a build that does not check whom it talks to.
        #[cfg(feature = "test-hooks")]
        if std::env::var_os("NABEDRA_TEST_TRUST_ANY_MACHINE").is_some() {
            return Ok(ServerCertVerified::assertion());
        }
        let key = key_of(end_entity).ok_or(rustls::CertificateError::BadEncoding)?;
        let right = match self {
            Self::Key(expected) => key == *expected,
            Self::Fingerprint(expected) => token::fingerprint(&key) == *expected,
        };
        if right {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::CertificateError::ApplicationVerificationFailure.into())
        }
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(no_tls12())
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        key: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        signed(message, key, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// The handshake proves that the other side has the key it shows. Whether that key belongs to a
/// machine is asked after it, because a machine that joins is not on the list yet.
#[derive(Debug)]
struct AnyKey;

impl ClientCertVerifier for AnyKey {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }
    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        key_of(end_entity)
            .map(|_| ClientCertVerified::assertion())
            .ok_or_else(|| rustls::CertificateError::BadEncoding.into())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(no_tls12())
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        key: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        signed(message, key, signature)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}
