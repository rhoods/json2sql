# Certificats de test

Aucune de ces clés n'est un secret : elles ne protègent rien et ne servent à aucun serveur réel.

- `self_signed.crt` et `self_signed.key` : un certificat auto-signé (EC P-256, `CN=json2sql-test`), pour le connecteur
  qui ne vérifie pas le certificat (`any_cert`, `src/db/tls.rs`, #247), et comme CA étrangère dans les tests de
  vérification.
- `ca.crt` : une CA de test (`CN=json2sql-test-ca`) ; sa clé n'est pas gardée.
- `server.crt` et `server.key` : un certificat serveur signé par `ca.crt`, pour `localhost` et `127.0.0.1`
  (`extendedKeyUsage=serverAuth`), pour les tests de `verify-ca` / `verify-full` (#259) et un PostgreSQL de test
  (`ssl_cert_file` / `ssl_key_file`).

Validité : 100 ans. Régénérer (dans ce dossier) :

```bash
openssl req -new -x509 -days 36500 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj "/CN=json2sql-test" -keyout self_signed.key -out self_signed.crt
openssl req -new -x509 -days 36500 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj "/CN=json2sql-test-ca" -keyout /tmp/ca.key -out ca.crt
openssl req -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj "/CN=localhost" -keyout server.key -out /tmp/server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n' > /tmp/ext.cnf
openssl x509 -req -in /tmp/server.csr -CA ca.crt -CAkey /tmp/ca.key -CAcreateserial -days 36500 \
  -extfile /tmp/ext.cnf -out server.crt
rm -f /tmp/ca.key /tmp/server.csr /tmp/ext.cnf ca.srl
```
