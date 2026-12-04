# Certificat de test

`self_signed.crt` et `self_signed.key` : un certificat auto-signé (EC P-256, `CN=json2sql-test`) et sa clé, générés
pour le seul test `the_connector_completes_a_handshake_with_a_self_signed_certificate` (`src/db/connection.rs`, #247).
La clé n'est pas un secret : elle ne protège rien et ne sert à aucun serveur.

Régénérer :

```bash
openssl req -new -x509 -days 36500 -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -subj "/CN=json2sql-test" -keyout self_signed.key -out self_signed.crt
```
