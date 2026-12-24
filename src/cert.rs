use base64::Engine;
use time::Duration;
use time::OffsetDateTime;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, SanType,
};

pub struct Issued {
    pub cert_pem: String,
    pub key_pem: String,
    /// Base64 SHA-256 of the leaf SubjectPublicKeyInfo.
    /// Chrome's `--ignore-certificate-errors-spki-list` accepts exactly this.
    pub spki_sha256: String,
}

pub fn issue() -> Result<Issued, String> {
    let not_before = OffsetDateTime::now_utc()
        .checked_sub(Duration::days(1))
        .ok_or("cert not_before")?;
    let not_after = OffsetDateTime::now_utc()
        .checked_add(Duration::days(365))
        .ok_or("cert not_after")?;

    let mut ca_params =
        CertificateParams::new(Vec::<String>::new()).map_err(|err| err.to_string())?;
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "captcha-local-ca");
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params.not_before = not_before;
    ca_params.not_after = not_after;
    let ca_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let ca_cert = ca_params
        .self_signed(&ca_key)
        .map_err(|err| err.to_string())?;

    let mut leaf_params = CertificateParams::new(vec!["challenges.cloudflare.com".into()])
        .map_err(|err| err.to_string())?;
    leaf_params
        .distinguished_name
        .push(DnType::CommonName, "challenges.cloudflare.com");
    leaf_params.subject_alt_names = vec![SanType::DnsName(
        "challenges.cloudflare.com"
            .try_into()
            .map_err(|err: rcgen::Error| err.to_string())?,
    )];
    leaf_params.is_ca = IsCa::NoCa;
    leaf_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    leaf_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    leaf_params.not_before = not_before;
    leaf_params.not_after = not_after;
    let leaf_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let leaf = leaf_params
        .signed_by(&leaf_key, &ca_cert, &ca_key)
        .map_err(|err| err.to_string())?;

    Ok(Issued {
        cert_pem: leaf.pem(),
        key_pem: leaf_key.serialize_pem(),
        spki_sha256: spki_sha256(leaf.der())?,
    })
}

fn spki_sha256(der: &[u8]) -> Result<String, String> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).map_err(|err| err.to_string())?;
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(cert.public_key().raw);
    Ok(base64::engine::general_purpose::STANDARD.encode(digest))
}
