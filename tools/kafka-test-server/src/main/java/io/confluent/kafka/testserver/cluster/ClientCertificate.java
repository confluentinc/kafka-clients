// Copyright 2026 Confluent Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.confluent.kafka.testserver.cluster;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;

import org.bouncycastle.asn1.DERUTF8String;
import org.bouncycastle.asn1.x500.X500NameBuilder;
import org.bouncycastle.asn1.x500.style.BCStyle;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.PKCS8Generator;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8EncryptorBuilder;
import org.bouncycastle.operator.OperatorCreationException;

/**
 * A client's key and certificate in every format Java's clients read, and trust stores for the brokers.
 *
 * @param jks the key store, JKS
 * @param pkcs12 the key store, PKCS12 as current JDKs write it
 * @param legacyPkcs12 the key store, PKCS12 as JDKs before 8u301 and 11.0.12 wrote it
 * @param chainPem the certificate followed by the certificate of its CA
 * @param privateKeyPem the key, PKCS#8
 * @param encryptedPrivateKeyPem the key, PKCS#8 encrypted with the key password
 * @param trustStoreJks the CA of the brokers, JKS
 * @param trustStorePkcs12 the CA of the brokers, PKCS12
 */
public record ClientCertificate(byte[] jks, byte[] pkcs12, byte[] legacyPkcs12, String chainPem,
        String privateKeyPem, String encryptedPrivateKeyPem, byte[] trustStoreJks, byte[] trustStorePkcs12) {

    private static final String LEGACY_PKCS12 = "keystore.pkcs12.legacy";

    static ClientCertificate issue(CertificateAuthority issuer, CertificateAuthority trusted, String commonName,
            String storePassword, String keyPassword) throws GeneralSecurityException, IOException {
        KeyPair keys = CertificateAuthority.newKeyPair();
        X509Certificate certificate = issuer.sign(
                // The builder would read a plain text that starts with # as hexadecimal.
                new X500NameBuilder().addRDN(BCStyle.CN, new DERUTF8String(commonName)).build(), keys.getPublic(),
                KeyPurposeId.id_kp_clientAuth);
        Entry key = store -> store.setKeyEntry("client", keys.getPrivate(), keyPassword.toCharArray(),
                new X509Certificate[] {certificate, issuer.certificate()});
        Entry ca = store -> store.setCertificateEntry("ca", trusted.certificate());
        return new ClientCertificate(
                store("JKS", false, storePassword, key),
                store("PKCS12", false, storePassword, key),
                store("PKCS12", true, storePassword, key),
                BrokerCertificates.pem("CERTIFICATE", certificate.getEncoded())
                        + BrokerCertificates.pem("CERTIFICATE", issuer.certificate().getEncoded()),
                BrokerCertificates.pem("PRIVATE KEY", keys.getPrivate().getEncoded()),
                BrokerCertificates.pem("ENCRYPTED PRIVATE KEY", encrypt(keys.getPrivate(), keyPassword)),
                store("JKS", false, storePassword, ca),
                store("PKCS12", false, storePassword, ca));
    }

    private interface Entry {
        void addTo(KeyStore store) throws GeneralSecurityException;
    }

    // One at a time: the JDK reads the choice of the older algorithms from a property of the process.
    private static synchronized byte[] store(String type, boolean legacy, String password, Entry entry)
            throws GeneralSecurityException, IOException {
        if (legacy) {
            System.setProperty(LEGACY_PKCS12, "true");
        }
        try {
            KeyStore store = KeyStore.getInstance(type);
            store.load(null, null);
            entry.addTo(store);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            store.store(out, password.toCharArray());
            return out.toByteArray();
        } finally {
            System.clearProperty(LEGACY_PKCS12);
        }
    }

    // As `openssl pkcs8 -topk8 -v2 aes-256-cbc` does.
    private static byte[] encrypt(PrivateKey key, String password) throws GeneralSecurityException, IOException {
        try {
            return new JcaPKCS8Generator(key, new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC)
                    // The JDK's provider has the algorithm under another name.
                    .setProvider(new BouncyCastleProvider())
                    .setPRF(PKCS8Generator.PRF_HMACSHA256)
                    .setPassword(password.toCharArray())
                    .build()).generate().getContent();
        } catch (OperatorCreationException e) {
            throw new GeneralSecurityException("Cannot encrypt a private key", e);
        }
    }
}
