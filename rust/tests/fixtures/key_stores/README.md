# Key stores for unit tests

Files written by the tools people use, for tests that read key stores without Java. Except for the
two named `several`, they hold the same EC key with a chain of two certificates, or only its CA.

| File | Contents |
|---|---|
| `client.p12` | the key and its chain, PKCS12 |
| `client-legacy.p12` | the same, PKCS12 as Java wrote it before 8u301 and 11.0.12 |
| `client-openssl.p12` | the same, PKCS12 written by OpenSSL 3 |
| `client.jks` | the same, JKS, the key with a password of its own |
| `truststore.p12`, `truststore.jks` | the CA |
| `empty.p12`, `empty.jks` | nothing |
| `several.p12`, `several.jks` | the CA, an EC key `ec` and an RSA key `rsa` |

A test that needs PEM writes it from `client.p12`.

`KeyStoreFilesTest` of `tools/kafka-test-server` opens each of them with Java. They were made with
JDK 21 and OpenSSL 3 by these commands, run in this folder with `sh -e`. The first argument of `set`
is the password of every file, the second that of the key in `client.jks`:

```sh
set -- changeit key-changeit
rm -f *.p12 *.jks
ec="-keyalg EC -groupname secp256r1 -validity 36500"

keytool -genkeypair -alias ca -dname CN=ca -ext bc:c $ec -keystore client.p12 -storepass $1
keytool -genkeypair -alias client -dname CN=client -signer ca $ec -keystore client.p12 -storepass $1
for store in truststore.p12 several.p12; do
    keytool -exportcert -alias ca -keystore client.p12 -storepass $1 |
        keytool -importcert -noprompt -alias ca -keystore $store -storepass $1
done
keytool -delete -alias ca -keystore client.p12 -storepass $1
keytool -importkeystore -srckeystore truststore.p12 -srcstorepass $1 \
    -destkeystore truststore.jks -deststoretype JKS -deststorepass $1

keytool -J-Dkeystore.pkcs12.legacy -importkeystore -srckeystore client.p12 -srcstorepass $1 \
    -destkeystore client-legacy.p12 -deststorepass $1
keytool -importkeystore -srckeystore client.p12 -srcstorepass $1 -srcalias client \
    -destkeystore client.jks -deststoretype JKS -deststorepass $1 -destkeypass $2
openssl pkcs12 -in client.p12 -passin pass:$1 -nodes |
    openssl pkcs12 -export -name client -passout pass:$1 -out client-openssl.p12

for type in p12 jks; do
    cp truststore.$type empty.$type
    keytool -delete -alias ca -keystore empty.$type -storepass $1
done

keytool -genkeypair -alias ec -dname CN=ec $ec -keystore several.p12 -storepass $1
keytool -genkeypair -alias rsa -dname CN=rsa -keyalg RSA -keysize 2048 -validity 36500 \
    -keystore several.p12 -storepass $1
keytool -importkeystore -srckeystore several.p12 -srcstorepass $1 \
    -destkeystore several.jks -deststoretype JKS -deststorepass $1
```
