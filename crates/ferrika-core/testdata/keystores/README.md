# Keystore test fixtures

Small Java key and trust stores for the tests of
`ferrika_core::kafka::keystore` and the profile settings that use it. They
were made with `generate.sh` in this directory (keytool from Temurin 21 and
OpenSSL 3, in the `apache/kafka:3.9.0` image):

```bash
docker run --rm -v "$PWD:/out" -w /out --entrypoint sh apache/kafka:3.9.0 generate.sh
```

Every password below is a throw-away test value and every key is a test key
that protects nothing. Certificates are valid for 100 years.

| File | Format | Password(s) | Contents |
| --- | --- | --- | --- |
| `ca.pem` | PEM | - | Test CA certificate (`CN=Ferrika Test CA`, EC P-256) |
| `client.pem` | PEM | - | Client certificate (`CN=ferrika-client, O=Ferrika Test`) signed by the CA |
| `client-key.pem` | PEM, PKCS#8 | - | The client's private key, unencrypted |
| `truststore.jks` | JKS | store `trust-secret` | Trusted certificate `ca` |
| `truststore.p12` | PKCS#12 (keytool) | store `trust-secret` | Trusted certificate `ca` |
| `keystore.jks` | JKS | store `store-secret`, key `key-secret` | Private key `client`, chain client + CA |
| `keystore.p12` | PKCS#12 (keytool: PBES2/AES-256, HmacSHA256) | store `store-secret` | Private key `client`, chain client + CA |
| `keystore-legacy.p12` | PKCS#12 (OpenSSL `-legacy`: 3DES key, RC2-40 certificates, SHA-1 MAC) | store `store-secret` | Private key `client`, chain client + CA |
| `keystore-unicode.jks` | JKS | store `pässwört-秘密`, key `kéy-🔑` | Private key `unicode`, self-signed `CN=Ferrika Unicode Test` |
| `keystore-unicode.p12` | PKCS#12 (OpenSSL 3: PBES2/AES-256) | store `pässwört-秘密` | Private key `unicode` (`CN=cycle-client`) |
| `keystore-unicode-legacy.p12` | PKCS#12 (OpenSSL `-legacy`) | store `pässwört-秘密` | Private key `unicode` (`CN=cycle-client`) |
| `keystore-cycle.p12` | PKCS#12 (OpenSSL 3) | store `cycle-secret` | Private key `client` (`CN=cycle-client`) and CAs `Cycle A` and `Cycle B` that issue each other |

The tests compare what the stores yield with `ca.pem`, `client.pem` and
`client-key.pem`, so regenerate all files together. The non-ASCII and cycle stores
have their own keys and are only checked for what they hold.
