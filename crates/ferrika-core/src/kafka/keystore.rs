//! Java keystores and truststores (JKS and PKCS#12) for broker TLS.
//!
//! librdkafka reads PEM files and, with OpenSSL, a PKCS#12 keystore, but
//! not JKS files or PKCS#12 truststores. Ferrika reads both formats here
//! and hands the certificates and the key on in memory: as PEM text to
//! librdkafka (`ssl.ca.pem`, `ssl.certificate.pem`, `ssl.key.pem`) and as
//! DER to rustls for the native admin requests. Nothing is written to disk.
//!
//! The format is detected from the file's first bytes: `FE ED FE ED` is a
//! JKS store, a DER `SEQUENCE` is PKCS#12. JCEKS stores are refused.
//!
//! JKS layout (version 1 and 2): magic, version, entry count, then per
//! entry a tag (1 = private key, 2 = trusted certificate), the alias, a
//! timestamp and the entry; then a SHA-1 digest over the store password
//! (UTF-16BE), the bytes of "Mighty Aphrodite" and everything before the
//! digest. A private key is an `EncryptedPrivateKeyInfo` protected with
//! Sun's key protector: salt, the key XORed with a SHA-1 key stream derived
//! from the key password and the salt, and a SHA-1 check of the result.

use std::fmt;

use ring::digest::{digest, Context, SHA1_FOR_LEGACY_USE_ONLY};

use crate::error::{KafkaError, KafkaResult};

/// The format of a Java key or trust store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreFormat {
    /// Java's own format (`keytool -storetype JKS`, the default before Java 9).
    Jks,
    /// PKCS#12 (`.p12`, `.pfx`; keytool's default since Java 9, OpenSSL).
    Pkcs12,
}

impl StoreFormat {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Jks => "JKS",
            Self::Pkcs12 => "PKCS12",
        }
    }
}

/// A trusted certificate entry of a store (DER).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedCert {
    pub alias: String,
    pub der: Vec<u8>,
}

/// A private key entry: the certificate chain (leaf first, DER) and the
/// decrypted key (PKCS#8 DER). `Debug` leaves the key out.
#[derive(Clone, PartialEq, Eq)]
pub struct KeyEntry {
    pub alias: String,
    pub chain: Vec<Vec<u8>>,
    key: Vec<u8>,
}

impl fmt::Debug for KeyEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyEntry")
            .field("alias", &self.alias)
            .field("chain", &self.chain.len())
            .field("key", &"<redacted>")
            .finish()
    }
}

impl KeyEntry {
    /// The private key, PKCS#8 DER (unencrypted).
    pub fn private_key_der(&self) -> &[u8] {
        &self.key
    }

    /// The private key as unencrypted PKCS#8 PEM (`ssl.key.pem`).
    pub fn private_key_pem(&self) -> String {
        pem_block("PRIVATE KEY", &self.key)
    }

    /// The certificate chain as PEM, leaf first (`ssl.certificate.pem`).
    pub fn chain_pem(&self) -> String {
        self.chain
            .iter()
            .map(|der| pem_block("CERTIFICATE", der))
            .collect()
    }
}

/// What a store holds, read and decrypted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JavaStore {
    pub format: StoreFormat,
    pub trusted: Vec<TrustedCert>,
    pub keys: Vec<KeyEntry>,
}

/// One entry of a store, for display: never the key itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreEntry {
    pub alias: String,
    /// Whether this is a private key entry (else a trusted certificate).
    pub private_key: bool,
    /// Subject of the (leaf) certificate, `CN=...` form.
    pub subject: String,
    pub issuer: String,
    /// End of the certificate's validity, Unix seconds; `None` when the
    /// certificate cannot be parsed.
    pub not_after: Option<i64>,
    /// Certificates in the chain (1 for a trusted certificate).
    pub chain_length: usize,
}

impl StoreEntry {
    /// The end of validity as an RFC 3339 UTC time.
    pub fn not_after_text(&self) -> Option<String> {
        self.not_after
            .and_then(|secs| jiff::Timestamp::from_second(secs).ok())
            .map(|t| t.strftime("%Y-%m-%dT%H:%M:%SZ").to_string())
    }

    /// Whether the certificate has expired at `now` (Unix seconds).
    pub fn expired_at(&self, now: i64) -> bool {
        self.not_after.is_some_and(|end| end < now)
    }
}

impl JavaStore {
    /// Reads the store at `path`. `password` is the store password (a JKS
    /// truststore can be read without one; its integrity is then not
    /// checked); `key_password` decrypts JKS private keys and defaults to
    /// the store password. Errors name the file but never a password.
    pub fn read(
        path: &str,
        password: Option<&str>,
        key_password: Option<&str>,
    ) -> KafkaResult<Self> {
        let bytes = std::fs::read(path)
            .map_err(|e| KafkaError::config(format!("Cannot read keystore '{path}': {e}")))?;
        Self::parse(&bytes, password, key_password)
            .map_err(|e| KafkaError::config(format!("Keystore '{path}': {}", error_text(&e))))
    }

    /// Parses a store from its bytes; see [`Self::read`].
    pub fn parse(
        bytes: &[u8],
        password: Option<&str>,
        key_password: Option<&str>,
    ) -> KafkaResult<Self> {
        match detect(bytes)? {
            StoreFormat::Jks => parse_jks(bytes, password, key_password.or(password)),
            StoreFormat::Pkcs12 => parse_pkcs12(bytes, password),
        }
    }

    /// The trusted certificates as one PEM bundle (`ssl.ca.pem`).
    pub fn trusted_pem(&self) -> String {
        self.trusted
            .iter()
            .map(|c| pem_block("CERTIFICATE", &c.der))
            .collect()
    }

    /// The one private key entry of a keystore.
    pub fn single_key(&self) -> KafkaResult<&KeyEntry> {
        match self.keys.as_slice() {
            [key] => Ok(key),
            [] => Err(KafkaError::config("no private key entry in the keystore")),
            many => Err(KafkaError::config(format!(
                "the keystore has {} private keys ({}); keep only the client's",
                many.len(),
                many.iter()
                    .map(|k| k.alias.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))),
        }
    }

    /// Every entry, private keys first, for display.
    pub fn entries(&self) -> Vec<StoreEntry> {
        let keys = self.keys.iter().map(|k| {
            let leaf = k.chain.first().map(Vec::as_slice).unwrap_or_default();
            describe(&k.alias, true, leaf, k.chain.len())
        });
        let trusted = self
            .trusted
            .iter()
            .map(|c| describe(&c.alias, false, &c.der, 1));
        keys.chain(trusted).collect()
    }
}

/// The message of a config error without the variant's prefix.
fn error_text(e: &KafkaError) -> String {
    match e {
        KafkaError::Config(msg) => msg.clone(),
        other => other.to_string(),
    }
}

fn describe(alias: &str, private_key: bool, der: &[u8], chain_length: usize) -> StoreEntry {
    let parsed = x509_parser::parse_x509_certificate(der).ok();
    let (subject, issuer, not_after) = match parsed {
        Some((_, cert)) => (
            cert.subject().to_string(),
            cert.issuer().to_string(),
            Some(cert.validity().not_after.timestamp()),
        ),
        None => ("(unreadable certificate)".to_string(), String::new(), None),
    };
    StoreEntry {
        alias: alias.to_string(),
        private_key,
        subject,
        issuer,
        not_after,
        chain_length,
    }
}

const JKS_MAGIC: [u8; 4] = [0xFE, 0xED, 0xFE, 0xED];
const JCEKS_MAGIC: [u8; 4] = [0xCE, 0xCE, 0xCE, 0xCE];

fn detect(bytes: &[u8]) -> KafkaResult<StoreFormat> {
    if bytes.starts_with(&JKS_MAGIC) {
        Ok(StoreFormat::Jks)
    } else if bytes.starts_with(&JCEKS_MAGIC) {
        Err(KafkaError::config(
            "JCEKS stores are not supported; convert it with \
             `keytool -importkeystore -deststoretype PKCS12`",
        ))
    } else if bytes.starts_with(b"-----BEGIN") {
        Err(KafkaError::config(
            "this is a PEM file, not a keystore; use the ssl_ca_location / \
             ssl_certificate_location / ssl_key_location settings for PEM files",
        ))
    } else if bytes.first() == Some(&0x30) {
        Ok(StoreFormat::Pkcs12)
    } else {
        Err(KafkaError::config(
            "not a JKS or PKCS#12 store (unknown file format)",
        ))
    }
}

fn parse_pkcs12(bytes: &[u8], password: Option<&str>) -> KafkaResult<JavaStore> {
    use p12_keystore::{KeyStore, KeyStoreEntry};
    let store = KeyStore::from_pkcs12(bytes, password.unwrap_or_default()).map_err(|e| {
        KafkaError::config(format!(
            "cannot open the PKCS#12 store (wrong password or damaged file): {e}"
        ))
    })?;
    let mut trusted = Vec::new();
    let mut keys = Vec::new();
    for (alias, entry) in store.entries() {
        match entry {
            KeyStoreEntry::Certificate(cert) => trusted.push(TrustedCert {
                alias: alias.clone(),
                der: cert.as_der().to_vec(),
            }),
            KeyStoreEntry::PrivateKeyChain(chain) => keys.push(KeyEntry {
                alias: alias.clone(),
                chain: chain.chain().iter().map(|c| c.as_der().to_vec()).collect(),
                key: chain.key().to_vec(),
            }),
            // Secret (symmetric) keys play no part in TLS.
            KeyStoreEntry::Secret(_) => {}
        }
    }
    Ok(JavaStore {
        format: StoreFormat::Pkcs12,
        trusted,
        keys,
    })
}

/// A bounds-checked big-endian reader over the store bytes.
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> KafkaResult<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| KafkaError::config("the JKS file is truncated or damaged"))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u16(&mut self) -> KafkaResult<u16> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> KafkaResult<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    /// A Java `writeUTF` string (modified UTF-8; aliases are ASCII in practice).
    fn utf(&mut self) -> KafkaResult<String> {
        let len = self.u16()?;
        Ok(String::from_utf8_lossy(self.take(usize::from(len))?).into_owned())
    }

    /// A length-prefixed byte block.
    fn block(&mut self) -> KafkaResult<&'a [u8]> {
        let len = self.u32()?;
        self.take(len as usize)
    }

    /// A certificate: in version 2 its type ("X.509") comes first.
    fn certificate(&mut self, version: u32) -> KafkaResult<Vec<u8>> {
        if version == 2 {
            let kind = self.utf()?;
            if kind != "X.509" {
                return Err(KafkaError::config(format!(
                    "unsupported certificate type '{kind}' in the JKS file"
                )));
            }
        }
        Ok(self.block()?.to_vec())
    }
}

/// UTF-16BE bytes of a password, as Java's `char[]` hashes them.
fn password_bytes(password: &str) -> Vec<u8> {
    password.encode_utf16().flat_map(u16::to_be_bytes).collect()
}

fn parse_jks(
    bytes: &[u8],
    password: Option<&str>,
    key_password: Option<&str>,
) -> KafkaResult<JavaStore> {
    const DIGEST_LEN: usize = 20;
    let mut r = Reader { bytes, pos: 4 };
    let version = r.u32()?;
    if version != 1 && version != 2 {
        return Err(KafkaError::config(format!(
            "unsupported JKS version {version}"
        )));
    }
    let count = r.u32()?;
    let mut trusted = Vec::new();
    let mut encrypted_keys = Vec::new();
    for _ in 0..count {
        let tag = r.u32()?;
        let alias = r.utf()?;
        let _created = r.take(8)?;
        match tag {
            1 => {
                let protected = r.block()?;
                let chain_len = r.u32()?;
                let mut chain = Vec::new();
                for _ in 0..chain_len {
                    chain.push(r.certificate(version)?);
                }
                encrypted_keys.push((alias, protected, chain));
            }
            2 => {
                let der = r.certificate(version)?;
                trusted.push(TrustedCert { alias, der });
            }
            other => {
                return Err(KafkaError::config(format!(
                    "unsupported JKS entry type {other} (alias '{alias}')"
                )))
            }
        }
    }
    let body_end = r.pos;
    let stored_digest = r.take(DIGEST_LEN)?;
    if r.pos != bytes.len() {
        return Err(KafkaError::config("unexpected data after the JKS store"));
    }
    // Without a password Java reads a store unchecked; so does Ferrika
    // (truststores are often shared without one).
    if let Some(password) = password {
        let mut ctx = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
        ctx.update(&password_bytes(password));
        ctx.update(b"Mighty Aphrodite");
        ctx.update(&bytes[..body_end]);
        if ctx.finish().as_ref() != stored_digest {
            return Err(KafkaError::config(
                "the JKS integrity check failed: wrong store password or damaged file",
            ));
        }
    }
    let mut keys = Vec::new();
    for (alias, protected, chain) in encrypted_keys {
        let password = key_password.ok_or_else(|| {
            KafkaError::config(format!(
                "the private key '{alias}' needs the keystore password"
            ))
        })?;
        let key = recover_jks_key(protected, password).map_err(|e| {
            KafkaError::config(format!("private key '{alias}': {}", error_text(&e)))
        })?;
        keys.push(KeyEntry { alias, chain, key });
    }
    Ok(JavaStore {
        format: StoreFormat::Jks,
        trusted,
        keys,
    })
}

/// DER encoding of OID 1.3.6.1.4.1.42.2.17.1.1, Sun's JKS key protector.
const JKS_KEY_PROTECTOR_OID: [u8; 10] =
    [0x2b, 0x06, 0x01, 0x04, 0x01, 0x2a, 0x02, 0x11, 0x01, 0x01];

/// Decrypts a JKS private key (`EncryptedPrivateKeyInfo` with Sun's key
/// protector) to PKCS#8 DER.
fn recover_jks_key(protected: &[u8], password: &str) -> KafkaResult<Vec<u8>> {
    const SALT_LEN: usize = 20;
    const CHECK_LEN: usize = 20;
    let bad = || KafkaError::config("malformed encrypted key");
    // EncryptedPrivateKeyInfo ::= SEQUENCE { AlgorithmIdentifier, OCTET STRING }
    let (info, _) = der_element(protected, 0x30).ok_or_else(bad)?;
    let (algorithm, rest) = der_element(info, 0x30).ok_or_else(bad)?;
    let (oid, _) = der_element(algorithm, 0x06).ok_or_else(bad)?;
    if oid != JKS_KEY_PROTECTOR_OID {
        return Err(KafkaError::config(
            "unsupported key protection algorithm (only the JKS key protector is supported)",
        ));
    }
    let (data, _) = der_element(rest, 0x04).ok_or_else(bad)?;
    if data.len() < SALT_LEN + CHECK_LEN {
        return Err(bad());
    }
    let (salt, rest) = data.split_at(SALT_LEN);
    let (encrypted, check) = rest.split_at(rest.len() - CHECK_LEN);
    let password = password_bytes(password);
    let mut key = Vec::with_capacity(encrypted.len());
    let mut block = salt.to_vec();
    while key.len() < encrypted.len() {
        let mut ctx = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
        ctx.update(&password);
        ctx.update(&block);
        block = ctx.finish().as_ref().to_vec();
        for (k, e) in block.iter().zip(&encrypted[key.len()..]) {
            key.push(k ^ e);
        }
    }
    let mut verify = password;
    verify.extend_from_slice(&key);
    if digest(&SHA1_FOR_LEGACY_USE_ONLY, &verify).as_ref() != check {
        return Err(KafkaError::config("wrong key password"));
    }
    Ok(key)
}

/// The contents of the DER element at the start of `input` when its tag is
/// `tag`, and the bytes after it.
fn der_element(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    let (&found, rest) = input.split_first()?;
    if found != tag {
        return None;
    }
    let (&first, rest) = rest.split_first()?;
    let (len, rest) = if first < 0x80 {
        (usize::from(first), rest)
    } else {
        let n = usize::from(first & 0x7f);
        if n == 0 || n > 4 || rest.len() < n {
            return None;
        }
        let len = rest[..n]
            .iter()
            .fold(0usize, |acc, b| (acc << 8) | usize::from(*b));
        (len, &rest[n..])
    };
    (rest.len() >= len).then(|| rest.split_at(len))
}

/// A PEM block with 64-character lines.
pub fn pem_block(label: &str, der: &[u8]) -> String {
    let body = crate::codec::base64::encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in body.as_bytes().chunks(64) {
        out.push_str(&String::from_utf8_lossy(line));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRUST_JKS: &[u8] = include_bytes!("../../testdata/keystores/truststore.jks");
    const TRUST_P12: &[u8] = include_bytes!("../../testdata/keystores/truststore.p12");
    const KEY_JKS: &[u8] = include_bytes!("../../testdata/keystores/keystore.jks");
    const KEY_P12: &[u8] = include_bytes!("../../testdata/keystores/keystore.p12");
    const KEY_LEGACY_P12: &[u8] = include_bytes!("../../testdata/keystores/keystore-legacy.p12");
    const CA_PEM: &str = include_str!("../../testdata/keystores/ca.pem");
    const CLIENT_PEM: &str = include_str!("../../testdata/keystores/client.pem");
    const CLIENT_KEY_PEM: &str = include_str!("../../testdata/keystores/client-key.pem");

    /// The DER bodies of the PEM blocks in `pem`, line endings ignored.
    fn ders(pem: &str) -> Vec<Vec<u8>> {
        use rustls::pki_types::pem::PemObject;
        rustls::pki_types::CertificateDer::pem_slice_iter(pem.as_bytes())
            .map(|c| c.unwrap().to_vec())
            .collect()
    }

    fn key_der() -> Vec<u8> {
        use rustls::pki_types::pem::PemObject;
        rustls::pki_types::PrivatePkcs8KeyDer::from_pem_slice(CLIENT_KEY_PEM.as_bytes())
            .unwrap()
            .secret_pkcs8_der()
            .to_vec()
    }

    #[test]
    fn reads_truststores_in_both_formats() {
        let ca = ders(CA_PEM);
        for (bytes, format) in [
            (TRUST_JKS, StoreFormat::Jks),
            (TRUST_P12, StoreFormat::Pkcs12),
        ] {
            let store = JavaStore::parse(bytes, Some("trust-secret"), None).unwrap();
            assert_eq!(store.format, format);
            assert!(store.keys.is_empty());
            assert_eq!(store.trusted.len(), 1);
            assert_eq!(store.trusted[0].alias, "ca");
            assert_eq!(store.trusted[0].der, ca[0]);
            assert_eq!(ders(&store.trusted_pem()), ca);
            let entries = store.entries();
            assert_eq!(entries[0].subject, "CN=Ferrika Test CA");
            assert!(!entries[0].private_key);
            assert!(!entries[0].expired_at(1_800_000_000));
            assert!(entries[0].expired_at(i64::MAX));
            assert!(entries[0].not_after_text().unwrap().ends_with('Z'));
        }
        // A JKS truststore opens without a password, unchecked, as in Java.
        assert_eq!(
            JavaStore::parse(TRUST_JKS, None, None)
                .unwrap()
                .trusted
                .len(),
            1
        );
    }

    #[test]
    fn reads_keystores_in_every_format() {
        let chain = [ders(CLIENT_PEM), ders(CA_PEM)].concat();
        for (bytes, key_password, format) in [
            (KEY_JKS, Some("key-secret"), StoreFormat::Jks),
            (KEY_P12, None, StoreFormat::Pkcs12),
            (KEY_LEGACY_P12, None, StoreFormat::Pkcs12),
        ] {
            let store = JavaStore::parse(bytes, Some("store-secret"), key_password).unwrap();
            assert_eq!(store.format, format);
            let key = store.single_key().unwrap();
            assert_eq!(key.alias, "client");
            assert_eq!(key.chain, chain, "{format:?}");
            assert_eq!(key.private_key_der(), key_der(), "{format:?}");
            assert_eq!(ders(&key.chain_pem()), chain);
            assert!(key
                .private_key_pem()
                .starts_with("-----BEGIN PRIVATE KEY-----\n"));
            assert!(!format!("{key:?}").contains(&format!("{:?}", &key_der()[..8])));
            let entries = store.entries();
            assert_eq!(entries[0].alias, "client");
            assert!(entries[0].private_key);
            assert_eq!(entries[0].chain_length, 2);
            assert_eq!(entries[0].subject, "CN=ferrika-client, O=Ferrika Test");
            assert_eq!(entries[0].issuer, "CN=Ferrika Test CA");
        }
    }

    #[test]
    fn wrong_passwords_are_refused_without_echoing_them() {
        for bytes in [TRUST_JKS, TRUST_P12, KEY_JKS, KEY_P12, KEY_LEGACY_P12] {
            let err = JavaStore::parse(bytes, Some("not-the-password"), Some("key-secret"))
                .unwrap_err()
                .to_string();
            assert!(err.contains("password"), "{err}");
            assert!(!err.contains("not-the-password"), "{err}");
        }
        // JKS: the right store password but the wrong key password.
        let err = JavaStore::parse(KEY_JKS, Some("store-secret"), Some("nope"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("wrong key password") && err.contains("client"),
            "{err}"
        );
        // The key password defaults to the store password, which differs here.
        assert!(JavaStore::parse(KEY_JKS, Some("store-secret"), None).is_err());
        // A key cannot be read without any password.
        let err = JavaStore::parse(KEY_JKS, None, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("needs the keystore password"), "{err}");
    }

    #[test]
    fn damaged_and_foreign_files_are_refused() {
        let mut flipped = TRUST_JKS.to_vec();
        let middle = flipped.len() / 2;
        flipped[middle] ^= 1;
        let err = JavaStore::parse(&flipped, Some("trust-secret"), None).unwrap_err();
        assert!(err.to_string().contains("integrity"), "{err}");
        let truncated = &KEY_JKS[..KEY_JKS.len() - 30];
        assert!(JavaStore::parse(truncated, Some("store-secret"), None).is_err());
        let mut jceks = TRUST_JKS.to_vec();
        jceks[..4].copy_from_slice(&JCEKS_MAGIC);
        let err = JavaStore::parse(&jceks, None, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("JCEKS"), "{err}");
        let err = JavaStore::parse(CA_PEM.as_bytes(), None, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("PEM file"), "{err}");
        assert!(JavaStore::parse(b"", None, None).is_err());
        assert!(JavaStore::parse(&[0x30, 0x03, 0x02, 0x01], Some("x"), None).is_err());
    }

    #[test]
    fn read_names_the_file_and_single_key_wants_exactly_one() {
        let err = JavaStore::read("/no/such/ferrika.jks", Some("pw"), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("/no/such/ferrika.jks"), "{err}");
        let trust = JavaStore::parse(TRUST_P12, Some("trust-secret"), None).unwrap();
        assert!(trust
            .single_key()
            .unwrap_err()
            .to_string()
            .contains("no private key"));
        let mut two = JavaStore::parse(KEY_P12, Some("store-secret"), None).unwrap();
        let mut copy = two.keys[0].clone();
        copy.alias = "other".into();
        two.keys.push(copy);
        let err = two.single_key().unwrap_err().to_string();
        assert!(
            err.contains("2 private keys") && err.contains("other"),
            "{err}"
        );
    }

    #[test]
    fn der_reader_handles_long_lengths_and_bounds() {
        let mut long = vec![0x04, 0x81, 0x80];
        long.extend(vec![7u8; 0x80]);
        let (content, rest) = der_element(&long, 0x04).unwrap();
        assert_eq!(content.len(), 0x80);
        assert!(rest.is_empty());
        assert!(der_element(&long[..50], 0x04).is_none());
        assert!(der_element(&long, 0x30).is_none());
        assert!(der_element(&[0x04, 0x80], 0x04).is_none());
        assert_eq!(
            pem_block("X", &[1, 2, 3]),
            "-----BEGIN X-----\nAQID\n-----END X-----\n"
        );
    }
}
