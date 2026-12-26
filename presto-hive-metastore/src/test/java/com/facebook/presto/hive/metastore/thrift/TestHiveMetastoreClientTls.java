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

import com.facebook.airlift.security.pem.PemReader;
import com.facebook.presto.hive.HiveCommonClientConfig;
import com.facebook.presto.hive.MetastoreClientConfig;
import com.facebook.presto.hive.authentication.NoHiveMetastoreAuthentication;
import com.google.common.io.Resources;
import com.google.common.net.HostAndPort;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLSocket;

import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.base.Throwables.getRootCause;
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

    // The first bytes of a thrift message and of a TLS connection
    private static final int THRIFT_BINARY_PROTOCOL = 0x80;
    private static final int TLS_HANDSHAKE = 0x16;

    private ServerSocket serverSocket;
    private ExecutorService executor;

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
        Future<Integer> firstByte = executor.submit(() -> {
            try (Socket socket = serverSocket.accept()) {
                return socket.getInputStream().read();
            }
        });
        callMetastore(LOCALHOST, new ThriftHiveMetastoreConfig().setTlsEnabled(true), new MetastoreClientConfig());
        assertEquals(firstByte.get(10, SECONDS).intValue(), TLS_HANDSHAKE);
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

        // Version, command, reserved, address type 3, host name, port
        input.readFully(new byte[4]);
        input.readFully(new byte[input.readUnsignedByte() + 2]);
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
        Throwable cause = exception;
        while (cause != null && !(cause instanceof SSLHandshakeException)) {
            cause = cause.getCause();
        }
        assertTrue(cause != null, "Not refused in the TLS handshake: " + exception);
        assertTrue(getRootCause(cause).getMessage().contains(host), getRootCause(cause).getMessage());
    }

    private static ThriftHiveMetastoreConfig tlsConfig(String trustedCertificate)
    {
        return new ThriftHiveMetastoreConfig()
                .setTlsEnabled(true)
                .setTruststorePath(pemFile(trustedCertificate));
    }

    private static SSLContext serverContext(String certificateName)
            throws IOException, GeneralSecurityException
    {
        File pemFile = pemFile(certificateName);
        KeyStore keyStore = PemReader.loadKeyStore(pemFile, pemFile, Optional.empty());
        KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(keyStore, new char[0]);
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(keyManagerFactory.getKeyManagers(), null, null);
        return sslContext;
    }

    private static File pemFile(String certificateName)
    {
        return new File(Resources.getResource("metastore-tls/" + certificateName + ".pem").getPath());
    }
}
