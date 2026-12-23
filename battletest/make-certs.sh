#!/usr/bin/env bash
# Generates the certificate the TLS tests use: a CA, and a leaf signed by it
# with localhost in the SAN. Nothing here is committed. A private key does
# not belong in a public repository, and a self signed cert that rustls will
# accept as an end entity is a thirty second job to make.
#
# A leaf has to carry CA:FALSE. `openssl req -x509` alone produces a cert
# with CA:TRUE, which rustls refuses with CaUsedAsEndEntity.
#
# The TLS tests skip themselves when these files are missing, so this is
# only needed to run them.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
mkdir -p certs
cd certs

openssl req -x509 -newkey rsa:2048 -keyout ca-key.pem -out ca.pem \
  -days 3650 -nodes -subj "/CN=battletest-ca" 2>/dev/null

openssl req -newkey rsa:2048 -keyout key.pem -out leaf.csr \
  -nodes -subj "/CN=localhost" 2>/dev/null

printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n' > ext.cnf

openssl x509 -req -in leaf.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -out cert.pem -days 3650 -extfile ext.cnf 2>/dev/null

# A client certificate off the same CA, for the mTLS tests. clientAuth
# rather than serverAuth: rustls checks the EKU on the side it is for.
openssl req -newkey rsa:2048 -keyout client-key.pem -out client.csr \
  -nodes -subj "/CN=battletest-client" 2>/dev/null

printf 'basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n' > client-ext.cnf

openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -out client.pem -days 3650 -extfile client-ext.cnf 2>/dev/null

# A second CA and a leaf under it, to stand for a certificate the
# listener's trust root never signed.
openssl req -x509 -newkey rsa:2048 -keyout other-ca-key.pem -out other-ca.pem \
  -days 3650 -nodes -subj "/CN=battletest-other-ca" 2>/dev/null

openssl req -newkey rsa:2048 -keyout stranger-key.pem -out stranger.csr \
  -nodes -subj "/CN=battletest-stranger" 2>/dev/null

openssl x509 -req -in stranger.csr -CA other-ca.pem -CAkey other-ca-key.pem \
  -CAcreateserial -out stranger.pem -days 3650 -extfile client-ext.cnf 2>/dev/null

rm -f leaf.csr ext.cnf ca.srl client.csr client-ext.cnf stranger.csr other-ca.srl
echo "wrote $(pwd)/{ca.pem,cert.pem,key.pem,client.pem,client-key.pem,stranger.pem,stranger-key.pem}"
