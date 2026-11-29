#!/bin/sh
# Regenerates the keystore fixtures in this directory. Needs keytool (any
# JDK 11+) and OpenSSL 3. One way, from this directory:
#
#   docker run --rm -v "$PWD:/out" -w /out --entrypoint sh apache/kafka:3.9.0 generate.sh
#
# Every password is a throw-away test value; the keys protect nothing.
set -eu
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
days=36500

# A test CA and a client certificate it signs (EC P-256 keeps files small).
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$work/ca.key" -out ca.pem -days $days -subj "/CN=Ferrika Test CA"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -keyout "$work/client.key" -out "$work/client.csr" -subj "/CN=ferrika-client/O=Ferrika Test"
openssl x509 -req -in "$work/client.csr" -CA ca.pem -CAkey "$work/ca.key" \
  -CAcreateserial -out "$work/client.pem" -days $days

rm -f truststore.jks truststore.p12 keystore.jks keystore.p12 keystore-legacy.p12 \n  keystore-unicode.jks keystore-unicode.p12 keystore-unicode-legacy.p12 keystore-cycle.p12

# Truststores: one trusted certificate, alias "ca".
keytool -importcert -noprompt -alias ca -file ca.pem \
  -keystore truststore.jks -storetype JKS -storepass trust-secret
keytool -importcert -noprompt -alias ca -file ca.pem \
  -keystore truststore.p12 -storetype PKCS12 -storepass trust-secret

# Keystores: the client key and its chain (client, CA), alias "client".
openssl pkcs12 -export -in "$work/client.pem" -inkey "$work/client.key" \
  -certfile ca.pem -name client -out "$work/client-import.p12" -passout pass:import
# keytool's own PKCS#12 (PBES2 with AES-256, HmacSHA256 MAC).
keytool -importkeystore -noprompt -srckeystore "$work/client-import.p12" \
  -srcstoretype PKCS12 -srcstorepass import -alias client \
  -destkeystore keystore.p12 -deststoretype PKCS12 -deststorepass store-secret
# JKS, with a key password that differs from the store password.
keytool -importkeystore -noprompt -srckeystore "$work/client-import.p12" \
  -srcstoretype PKCS12 -srcstorepass import -alias client \
  -destkeystore keystore.jks -deststoretype JKS -deststorepass store-secret \
  -destkeypass key-secret
# Older PKCS#12 encryption (3DES key, RC2-40 certificates, SHA-1 MAC), as
# Java 8 and OpenSSL 1.x write it.
openssl pkcs12 -export -legacy -in "$work/client.pem" -inkey "$work/client.key" \
  -certfile ca.pem -name client -out keystore-legacy.p12 -passout pass:store-secret

# Non-ASCII passwords (Latin-1, CJK, and a key password outside the BMP),
# passed through files so no shell or locale re-encodes them. keytool refuses
# non-ASCII passwords for PBES2, so the PKCS#12 ones come from OpenSSL.
printf '%s' 'pässwört-秘密' > "$work/unicode-store.txt"
printf '%s' 'kéy-🔑' > "$work/unicode-key.txt"
keytool -genkeypair -noprompt -alias unicode -keyalg EC -groupname secp256r1   -dname "CN=Ferrika Unicode Test" -validity $days -keystore keystore-unicode.jks   -storetype JKS -storepass:file "$work/unicode-store.txt" -keypass:file "$work/unicode-key.txt"

# A key whose CA certificates issue each other (A by B, B by A); only the
# chain walk's cycle check ends it.
ec_key() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1"; }
ec_key "$work/a.key"; ec_key "$work/b.key"; ec_key "$work/leaf.key"
openssl req -x509 -new -key "$work/a.key" -subj "/CN=Cycle A" -days $days -out "$work/a0.pem"
openssl req -x509 -new -key "$work/b.key" -subj "/CN=Cycle B" -days $days -out "$work/b0.pem"
openssl req -new -key "$work/a.key" -subj "/CN=Cycle A" -out "$work/a.csr"
openssl req -new -key "$work/b.key" -subj "/CN=Cycle B" -out "$work/b.csr"
openssl req -new -key "$work/leaf.key" -subj "/CN=cycle-client" -out "$work/leaf.csr"
openssl x509 -req -in "$work/a.csr" -CA "$work/b0.pem" -CAkey "$work/b.key" -set_serial 2 -days $days -out "$work/a.pem"
openssl x509 -req -in "$work/b.csr" -CA "$work/a0.pem" -CAkey "$work/a.key" -set_serial 3 -days $days -out "$work/b.pem"
openssl x509 -req -in "$work/leaf.csr" -CA "$work/a0.pem" -CAkey "$work/a.key" -set_serial 4 -days $days -out "$work/leaf.pem"
cat "$work/a.pem" "$work/b.pem" > "$work/cycle.pem"
openssl pkcs12 -export -in "$work/leaf.pem" -inkey "$work/leaf.key" -certfile "$work/cycle.pem"   -name client -out keystore-cycle.p12 -passout pass:cycle-secret
openssl pkcs12 -export -in "$work/leaf.pem" -inkey "$work/leaf.key" -name unicode   -out keystore-unicode.p12 -passout "file:$work/unicode-store.txt"
openssl pkcs12 -export -legacy -in "$work/leaf.pem" -inkey "$work/leaf.key" -name unicode   -out keystore-unicode-legacy.p12 -passout "file:$work/unicode-store.txt"

# The PEM files the stores must convert to, for comparison in the tests.
cp "$work/client.pem" client.pem
openssl pkcs8 -topk8 -nocrypt -in "$work/client.key" -out client-key.pem
