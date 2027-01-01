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

import java.io.IOException;
import java.io.StringWriter;
import java.security.GeneralSecurityException;
import java.security.KeyPair;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.util.io.pem.PemObject;
import org.bouncycastle.util.io.pem.PemWriter;

/**
 * A CA and the server certificate it signed for {@code localhost} and {@code 127.0.0.1}, as PEM.
 *
 * @param caPem the CA certificate
 * @param certificatePem the server certificate followed by the CA certificate
 * @param privateKeyPem the server key, PKCS#8
 * @param authority the CA, to sign more certificates
 */
public record BrokerCertificates(String caPem, String certificatePem, String privateKeyPem,
        CertificateAuthority authority) {

    /**
     * Creates the CA and the certificate.
     *
     * @return both, with the server key
     * @throws GeneralSecurityException if a key or a certificate cannot be generated
     * @throws IOException if one of them cannot be encoded
     */
    public static BrokerCertificates generate() throws GeneralSecurityException, IOException {
        CertificateAuthority authority = new CertificateAuthority();
        KeyPair keys = CertificateAuthority.newKeyPair();
        String caPem = pem("CERTIFICATE", authority.certificate().getEncoded());
        String certificatePem = pem("CERTIFICATE", authority.sign(new X500Name("CN=localhost"), keys.getPublic(),
                KeyPurposeId.id_kp_serverAuth,
                new GeneralName(GeneralName.dNSName, "localhost"),
                new GeneralName(GeneralName.iPAddress, "127.0.0.1")).getEncoded());
        return new BrokerCertificates(caPem, certificatePem + caPem,
                pem("PRIVATE KEY", keys.getPrivate().getEncoded()), authority);
    }

    /**
     * Encodes a key or a certificate as PEM.
     *
     * @param type what it is, such as {@code PRIVATE KEY}
     * @param content its DER encoding
     * @return the PEM text, with {@code \n} at the end of each line on every platform
     * @throws IOException if it cannot be encoded
     */
    public static String pem(String type, byte[] content) throws IOException {
        StringWriter out = new StringWriter();
        try (PemWriter writer = new PemWriter(out)) {
            writer.writeObject(new PemObject(type, content));
        }
        // PemWriter ends the lines as the platform does. A carriage return would end a quoted JAAS value.
        return out.toString().replace("\r\n", "\n");
    }
}
