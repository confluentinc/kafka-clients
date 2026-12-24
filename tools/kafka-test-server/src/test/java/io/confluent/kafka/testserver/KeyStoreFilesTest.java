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

package io.confluent.kafka.testserver;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.bouncycastle.asn1.ASN1ObjectIdentifier;
import org.bouncycastle.asn1.nist.NISTObjectIdentifiers;
import org.bouncycastle.asn1.oiw.OIWObjectIdentifiers;
import org.bouncycastle.asn1.pkcs.PKCSObjectIdentifiers;
import org.junit.jupiter.api.Test;

/** The key store files of the Rust client's unit tests hold what their README says, as Java reads them. */
class KeyStoreFilesTest {

    /** The algorithms of a PKCS12 file as current tools write it. */
    static final List<ASN1ObjectIdentifier> CURRENT_PKCS12 =
            List.of(PKCSObjectIdentifiers.id_PBES2, NISTObjectIdentifiers.id_sha256);
    /** The algorithms of a PKCS12 file as Java wrote it before 8u301 and 11.0.12. */
    static final List<ASN1ObjectIdentifier> LEGACY_PKCS12 = List.of(PKCSObjectIdentifiers.pbeWithSHAAnd40BitRC2_CBC,
            PKCSObjectIdentifiers.pbeWithSHAAnd3_KeyTripleDES_CBC, OIWObjectIdentifiers.idSHA1);

    private static final Path FILES = Path.of("../../rust/tests/fixtures/key_stores");
    private static final String PASSWORD = "changeit";

    /** Which of the algorithms above a PKCS12 file names. */
    static List<ASN1ObjectIdentifier> algorithms(byte[] pkcs12) {
        String file = HexFormat.of().formatHex(pkcs12);
        return Stream.concat(CURRENT_PKCS12.stream(), LEGACY_PKCS12.stream())
                .filter(algorithm -> file.contains(HexFormat.of().formatHex(encode(algorithm))))
                .toList();
    }

    private static byte[] encode(ASN1ObjectIdentifier algorithm) {
        try {
            return algorithm.getEncoded();
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** Whether a file is JKS and not PKCS12: Java opens each of the two types as the other one too. */
    static boolean isJks(byte[] content) {
        return content[0] == (byte) 0xFE;
    }

    private static KeyStore open(String file) throws Exception {
        KeyStore store = KeyStore.getInstance(file.endsWith(".jks") ? "JKS" : "PKCS12");
        byte[] content = Files.readAllBytes(FILES.resolve(file));
        assertEquals(file.endsWith(".jks"), isJks(content), file);
        store.load(new ByteArrayInputStream(content), PASSWORD.toCharArray());
        return store;
    }

    private static Set<String> aliases(KeyStore store) throws Exception {
        return new TreeSet<>(Collections.list(store.aliases()));
    }

    private static void assertKeyMatches(KeyStore store, String alias, String password, String algorithm)
            throws Exception {
        Signature signature = Signature.getInstance(algorithm);
        signature.initSign((PrivateKey) store.getKey(alias, password.toCharArray()));
        byte[] signed = signature.sign();
        signature.initVerify(store.getCertificate(alias));
        assertTrue(signature.verify(signed), alias);
    }

    private static void assertClient(String file, String keyPassword) throws Exception {
        KeyStore store = open(file);
        assertEquals(Set.of("client"), aliases(store), file);
        assertKeyMatches(store, "client", keyPassword, "SHA256withECDSA");
        Certificate[] chain = store.getCertificateChain("client");
        assertArrayEquals(open("client.p12").getCertificateChain("client"), chain, file);
        assertEquals(2, chain.length, file);
        assertEquals("CN=client", ((X509Certificate) chain[0]).getSubjectX500Principal().getName(), file);
        chain[0].verify(chain[1].getPublicKey());
        assertEquals(open("truststore.p12").getCertificate("ca"), chain[1], file);
    }

    @Test
    void everyClientFileHoldsTheSameKeyAndChain() throws Exception {
        for (String file : List.of("client.p12", "client-legacy.p12", "client-openssl.p12")) {
            assertClient(file, PASSWORD);
            assertEquals(file.contains("legacy") ? LEGACY_PKCS12 : CURRENT_PKCS12,
                    algorithms(Files.readAllBytes(FILES.resolve(file))), file);
        }
        assertClient("client.jks", "key-changeit");
    }

    @Test
    void theOtherFilesHoldTheirEntries() throws Exception {
        for (String type : List.of("p12", "jks")) {
            KeyStore trustStore = open("truststore." + type);
            assertEquals(Set.of("ca"), aliases(trustStore), type);
            assertTrue(trustStore.isCertificateEntry("ca"), type);
            assertEquals(Set.of(), aliases(open("empty." + type)), type);

            KeyStore several = open("several." + type);
            assertEquals(Set.of("ca", "ec", "rsa"), aliases(several), type);
            assertTrue(several.isCertificateEntry("ca"), type);
            assertKeyMatches(several, "ec", PASSWORD, "SHA256withECDSA");
            assertKeyMatches(several, "rsa", PASSWORD, "SHA256withRSA");
        }
        assertEquals(open("truststore.p12").getCertificate("ca"), open("truststore.jks").getCertificate("ca"));
    }
}
