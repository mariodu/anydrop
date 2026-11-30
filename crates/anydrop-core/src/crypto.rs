use anyhow::{anyhow, Context, Result};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair, SanType};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName as RustlsDn, Error as TlsError, SignatureScheme};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone)]
pub struct DeviceIdentity {
    pub device_id: Uuid,
    pub cert_der: CertificateDer<'static>,
    pub key_pkcs8_der: Vec<u8>,
    pub fingerprint_sha256: String,
}

impl DeviceIdentity {
    pub fn load_or_generate(base_dir: &Path, device_id: Uuid, device_name: &str) -> Result<Self> {
        let cert_path = base_dir.join("identity_cert.der");
        let key_path = base_dir.join("identity_key.pkcs8");

        if cert_path.exists() && key_path.exists() {
            let cert_bytes = fs::read(&cert_path).context("failed reading identity_cert.der")?;
            let key_bytes = fs::read(&key_path).context("failed reading identity_key.pkcs8")?;
            let cert_der = CertificateDer::from(cert_bytes);
            let fp = cert_fingerprint_sha256(&cert_der);
            return Ok(Self {
                device_id,
                cert_der,
                key_pkcs8_der: key_bytes,
                fingerprint_sha256: fp,
            });
        }

        let key_pair = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256)
            .context("failed generating ECDSA P-256 identity key")?;
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, format!("AnyDrop {}", device_name));
        dn.push(DnType::OrganizationName, "AnyDrop P2P");
        params.distinguished_name = dn;
        params.subject_alt_names = vec![
            SanType::DnsName("anydrop.local".try_into()?),
            SanType::URI(format!("urn:anydrop:{}", device_id).try_into()?),
        ];

        let cert = params
            .self_signed(&key_pair)
            .context("failed self-signing device certificate")?;
        let cert_bytes = cert.der().to_vec();
        let key_bytes = key_pair.serialize_der();

        fs::write(&cert_path, &cert_bytes)?;
        fs::write(&key_path, &key_bytes)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600));
        }

        let cert_der = CertificateDer::from(cert_bytes);
        let fp = cert_fingerprint_sha256(&cert_der);
        Ok(Self {
            device_id,
            cert_der,
            key_pkcs8_der: key_bytes,
            fingerprint_sha256: fp,
        })
    }

    pub fn build_quinn_configs(&self) -> Result<(quinn::ServerConfig, quinn::ClientConfig)> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());

        let client_verifier = Arc::new(AnyDropMutualCertVerifier {
            provider: provider.clone(),
        });
        let mut tls_server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(
                vec![self.cert_der.clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key_pkcs8_der.clone())),
            )
            .context("failed creating rustls ServerConfig")?;
        tls_server.alpn_protocols = vec![b"anydrop/1".to_vec()];

        let server_verifier = Arc::new(AnyDropMutualCertVerifier {
            provider: provider.clone(),
        });
        let mut tls_client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(server_verifier)
            .with_client_auth_cert(
                vec![self.cert_der.clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key_pkcs8_der.clone())),
            )
            .context("failed creating rustls ClientConfig")?;
        tls_client.alpn_protocols = vec![b"anydrop/1".to_vec()];

        let mut transport = quinn::TransportConfig::default();
        transport.keep_alive_interval(Some(Duration::from_secs(10)));
        transport.max_idle_timeout(Some(Duration::from_secs(45).try_into()?));
        transport.stream_receive_window((32 * 1024 * 1024u32).into());
        transport.receive_window((128 * 1024 * 1024u32).into());
        transport.send_window(128 * 1024 * 1024);
        let transport = Arc::new(transport);

        let mut server_cfg =
            quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls_server)?));
        server_cfg.transport_config(transport.clone());

        let mut client_cfg =
            quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls_client)?));
        client_cfg.transport_config(transport);

        Ok((server_cfg, client_cfg))
    }
}

pub fn cert_fingerprint_sha256(cert: &CertificateDer<'_>) -> String {
    let mut hasher = Sha256::new();
    hasher.update(cert.as_ref());
    hex::encode(hasher.finalize())
}

/// Derives a symmetric 6-digit Short Authentication String (SAS) PIN from both
/// peers' TLS 1.3 X.509 certificate SHA-256 fingerprints, preventing MITM attacks.
pub fn derive_pairing_pin(fp_a: &str, fp_b: &str) -> String {
    let a = fp_a.to_ascii_lowercase();
    let b = fp_b.to_ascii_lowercase();
    let (first, second) = if a <= b { (a, b) } else { (b, a) };
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"anydrop-sas-pin-v1:");
    hasher.update(first.as_bytes());
    hasher.update(b":");
    hasher.update(second.as_bytes());
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();
    let num = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) % 1_000_000;
    format!("{:03}-{:03}", num / 1000, num % 1000)
}

/// Extracts the remote peer's verified TLS 1.3 certificate SHA-256 fingerprint
/// directly from an established QUIC connection.
pub fn peer_cert_fingerprint(conn: &quinn::Connection) -> Result<String> {
    let identity = conn
        .peer_identity()
        .ok_or_else(|| anyhow!("QUIC connection missing peer TLS identity"))?;
    let certs = identity
        .downcast::<Vec<CertificateDer<'static>>>()
        .map_err(|_| anyhow!("unexpected peer_identity type in quinn"))?;
    let leaf = certs
        .first()
        .ok_or_else(|| anyhow!("peer presented empty certificate chain"))?;
    Ok(cert_fingerprint_sha256(leaf))
}

/// Custom mutual TLS 1.3 verifier for peer-to-peer self-signed X.509 device identities.
/// Cryptographic possession of the private key is enforced by rustls's TLS 1.3
/// `CertificateVerify` signature verification (`verify_tls13_signature`), while trust
/// level (Paired Trusted vs Unpaired Ask-Every-Time) is enforced at the protocol layer
/// using the authenticated certificate fingerprint.
#[derive(Debug)]
struct AnyDropMutualCertVerifier {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for AnyDropMutualCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, TlsError> {
        if end_entity.is_empty() {
            return Err(TlsError::General("empty server certificate".into()));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ClientCertVerifier for AnyDropMutualCertVerifier {
    fn root_hint_subjects(&self) -> &[RustlsDn] {
        &[]
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, TlsError> {
        if end_entity.is_empty() {
            return Err(TlsError::General("empty client certificate".into()));
        }
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}
