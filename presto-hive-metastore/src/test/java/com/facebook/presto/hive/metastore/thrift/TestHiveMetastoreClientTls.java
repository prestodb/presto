/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.facebook.presto.hive.metastore.thrift;

import com.facebook.presto.hive.HiveCommonClientConfig;
import com.facebook.presto.hive.MetastoreClientConfig;
import com.facebook.presto.hive.authentication.NoHiveMetastoreAuthentication;
import com.google.common.net.HostAndPort;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.CertPathBuilderException;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.base.Throwables.getRootCause;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestHiveMetastoreClientTls
{
    private static final String LOCALHOST = "localhost";
    private static final String METASTORE = "metastore.example.net";
    private static final String STORE_PASSWORD = "password";

    // The first byte of a thrift message
    private static final int THRIFT_BINARY_PROTOCOL = 0x80;

    private Path storeDirectory;
    private ServerSocket serverSocket;
    private ExecutorService executor;

    @BeforeClass
    public void createKeyStores()
            throws Exception
    {
        storeDirectory = Files.createTempDirectory("metastore-tls");
        createKeyStore(LOCALHOST);
        createKeyStore(METASTORE);
    }

    @AfterClass(alwaysRun = true)
    public void deleteKeyStores()
            throws IOException
    {
        if (storeDirectory != null) {
            deleteRecursively(storeDirectory, ALLOW_INSECURE);
        }
    }

    @BeforeMethod
    public void setUp()
            throws IOException
    {
        serverSocket = new ServerSocket(0, 1, InetAddress.getByName(LOCALHOST));
        executor = newSingleThreadExecutor();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown()
            throws IOException
    {
        serverSocket.close();
        executor.shutdownNow();
    }

    @Test
    public void testCertificateForHostName()
            throws Exception
    {
        Future<Integer> firstByte = startMetastore(LOCALHOST, false);
        callMetastore(LOCALHOST, tlsConfig(LOCALHOST), new MetastoreClientConfig());
        assertEquals(firstByte.get(10, SECONDS).intValue(), THRIFT_BINARY_PROTOCOL);
    }

    @Test
    public void testCertificateForOtherHostName()
            throws Exception
    {
        startMetastore(METASTORE, false);
        Exception exception = callMetastore(LOCALHOST, tlsConfig(METASTORE), new MetastoreClientConfig());
        assertHostNameRefused(exception, LOCALHOST);
    }

    @Test
    public void testHostNameVerificationDisabled()
            throws Exception
    {
        Future<Integer> firstByte = startMetastore(METASTORE, false);
        callMetastore(LOCALHOST, tlsConfig(METASTORE).setVerifyHostnames(false), new MetastoreClientConfig());
        assertEquals(firstByte.get(10, SECONDS).intValue(), THRIFT_BINARY_PROTOCOL);
    }

    @Test
    public void testHostNameBehindSocksProxy()
            throws Exception
    {
        MetastoreClientConfig proxyConfig = new MetastoreClientConfig()
                .setMetastoreSocksProxy(HostAndPort.fromParts(LOCALHOST, serverSocket.getLocalPort()));

        Future<Integer> firstByte = startMetastore(METASTORE, true);
        callMetastore(METASTORE, tlsConfig(METASTORE), proxyConfig);
        assertEquals(firstByte.get(10, SECONDS).intValue(), THRIFT_BINARY_PROTOCOL);

        // A certificate for the proxy is not one for the metastore
        startMetastore(LOCALHOST, true);
        Exception exception = callMetastore(METASTORE, tlsConfig(LOCALHOST), proxyConfig);
        assertHostNameRefused(exception, METASTORE);
    }

    @Test
    public void testTlsWithoutKeyStoreAndTrustStore()
            throws Exception
    {
        // The connection is encrypted, and the default trust store of the JVM does not trust the certificate
        startMetastore(LOCALHOST, false);
        Exception exception = callMetastore(LOCALHOST, new ThriftHiveMetastoreConfig().setTlsEnabled(true), new MetastoreClientConfig());
        Throwable cause = getRootCause(findHandshakeException(exception));
        assertTrue(cause instanceof CertPathBuilderException, "Not refused by the trust store: " + cause);
    }

    /**
     * Accepts one connection as a metastore with the certificate for {@code certificateName}, behind
     * a SOCKS proxy if {@code socksProxy} is set, and returns the first byte that it receives over TLS.
     */
    private Future<Integer> startMetastore(String certificateName, boolean socksProxy)
    {
        return executor.submit(() -> {
            try (Socket socket = serverSocket.accept()) {
                if (socksProxy) {
                    acceptSocksRequest(socket);
                }
                SSLSocket sslSocket = (SSLSocket) serverContext(certificateName).getSocketFactory().createSocket(socket, null, true);
                sslSocket.setUseClientMode(false);
                return sslSocket.getInputStream().read();
            }
        });
    }

    private static void acceptSocksRequest(Socket socket)
            throws IOException
    {
        // Version, authentication methods
        DataInputStream input = new DataInputStream(socket.getInputStream());
        input.readUnsignedByte();
        input.readFully(new byte[input.readUnsignedByte()]);
        socket.getOutputStream().write(new byte[] {5, 0});

        // Version, command, reserved, address type, address, port. The address is
        // a host name (3) unless the client was able to resolve it to IPv4 (1) or IPv6 (4).
        input.readFully(new byte[3]);
        int addressType = input.readUnsignedByte();
        int addressLength = addressType == 3 ? input.readUnsignedByte() : (addressType == 1 ? 4 : 16);
        input.readFully(new byte[addressLength + 2]);
        socket.getOutputStream().write(new byte[] {5, 0, 0, 1, 0, 0, 0, 0, 0, 0});
    }

    /**
     * Sends a request, which always fails because the metastore does not answer it.
     */
    private Exception callMetastore(String host, ThriftHiveMetastoreConfig config, MetastoreClientConfig clientConfig)
    {
        HiveMetastoreClientFactory factory = new HiveMetastoreClientFactory(clientConfig, config, new NoHiveMetastoreAuthentication(), new HiveCommonClientConfig());
        return expectThrows(Exception.class, () -> {
            try (HiveMetastoreClient client = factory.create(HostAndPort.fromParts(host, serverSocket.getLocalPort()), Optional.empty())) {
                client.getAllDatabases();
            }
        });
    }

    private static void assertHostNameRefused(Exception exception, String host)
    {
        Throwable cause = getRootCause(findHandshakeException(exception));
        assertTrue(cause.getMessage().contains(host), cause.getMessage());
    }

    private static Throwable findHandshakeException(Exception exception)
    {
        Throwable cause = exception;
        while (cause != null && !(cause instanceof SSLHandshakeException)) {
            cause = cause.getCause();
        }
        assertTrue(cause != null, "Not refused in the TLS handshake: " + exception);
        return cause;
    }

    private ThriftHiveMetastoreConfig tlsConfig(String trustedCertificate)
    {
        return new ThriftHiveMetastoreConfig()
                .setTlsEnabled(true)
                .setTruststorePath(keyStorePath(trustedCertificate).toFile())
                .setTrustStorePassword(STORE_PASSWORD);
    }

    private SSLContext serverContext(String certificateName)
            throws IOException, GeneralSecurityException
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(keyStorePath(certificateName))) {
            keyStore.load(input, STORE_PASSWORD.toCharArray());
        }
        KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(keyStore, STORE_PASSWORD.toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(keyManagerFactory.getKeyManagers(), null, null);
        return sslContext;
    }

    /**
     * Creates a key store with a new key and a self-signed certificate for {@code certificateName}.
     */
    private void createKeyStore(String certificateName)
            throws IOException, InterruptedException
    {
        Process process = new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "keytool").toString(),
                "-genkeypair",
                "-alias", "metastore",
                "-keyalg", "RSA",
                "-dname", "CN=" + certificateName,
                "-ext", "SAN=dns:" + certificateName,
                "-storetype", "PKCS12",
                "-storepass", STORE_PASSWORD,
                "-keystore", keyStorePath(certificateName).toString())
                .inheritIO()
                .start();
        assertTrue(process.waitFor(60, SECONDS), "keytool did not finish");
        assertEquals(process.exitValue(), 0);
    }

    private Path keyStorePath(String certificateName)
    {
        return storeDirectory.resolve(certificateName + ".p12");
    }
}
