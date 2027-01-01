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
package io.fatihmete.trino.olap;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.nio.charset.StandardCharsets.ISO_8859_1;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * TLS on the connection to the query port of the frontend, configured with the properties of the MySQL driver
 * in the connection URL.
 * <p>
 * The connections go through a relay that records what the connector sends. With TLS the statements must not
 * be readable in that record; without TLS they are, which shows that the record would reveal them.
 * <p>
 * Stream Load over HTTPS is tested here as well. The frontend serves HTTPS itself. The backend of StarRocks 4.2.1
 * does not, so its address is that of a proxy that terminates TLS, as an ingress or a load balancer would.
 */
class TestOlapMySqlTls
        extends BaseOlapMySqlTest
{
    private static final String PASSWORD = "changeit";

    private Path directory;
    private ServerSocket relay;
    private final ExecutorService relayExecutor = newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "tls-test-relay");
        thread.setDaemon(true);
        return thread;
    });
    private final ByteArrayOutputStream sentByConnector = new ByteArrayOutputStream();
    private HttpsServer backendProxy;
    private final AtomicInteger loadsThroughProxy = new AtomicInteger();

    @Override
    protected TestingOlapServer acquireServer()
    {
        try {
            directory = Files.createTempDirectory("olap-tls-test");
            // the certificate of the server, a truststore that holds it, and a truststore that holds another one
            keytool("-genkeypair",
                    "-alias",
                    "server",
                    "-keyalg",
                    "RSA",
                    "-keysize",
                    "2048",
                    "-validity",
                    "30",
                    "-dname",
                    "CN=starrocks-test",
                    "-ext",
                    "SAN=dns:localhost,ip:127.0.0.1",
                    "-keystore",
                    "server.p12",
                    "-storetype",
                    "PKCS12",
                    "-storepass",
                    PASSWORD,
                    "-keypass",
                    PASSWORD);
            keytool("-exportcert", "-alias", "server", "-keystore", "server.p12", "-storepass", PASSWORD, "-file", "server.crt");
            keytool("-importcert", "-noprompt", "-alias", "server", "-file", "server.crt", "-keystore", "trusted.p12", "-storetype", "PKCS12", "-storepass", PASSWORD);
            keytool("-genkeypair",
                    "-alias",
                    "other",
                    "-keyalg",
                    "RSA",
                    "-keysize",
                    "2048",
                    "-validity",
                    "30",
                    "-dname",
                    "CN=someone-else",
                    "-keystore",
                    "other.p12",
                    "-storetype",
                    "PKCS12",
                    "-storepass",
                    PASSWORD,
                    "-keypass",
                    PASSWORD);
            keytool("-exportcert", "-alias", "other", "-keystore", "other.p12", "-storepass", PASSWORD, "-file", "other.crt");
            keytool("-importcert", "-noprompt", "-alias", "other", "-file", "other.crt", "-keystore", "untrusted.p12", "-storetype", "PKCS12", "-storepass", PASSWORD);

            TestingOlapServer tlsServer = TestingOlapServer.withTls(dialect(), directory.resolve("server.p12"), PASSWORD);
            URI frontend = URI.create(tlsServer.getJdbcUrl().substring("jdbc:".length()));
            relay = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            relayExecutor.execute(() -> acceptConnections(frontend.getHost(), frontend.getPort()));
            return tlsServer;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected void releaseServer()
    {
        server.close();
    }

    private synchronized HttpsServer backendProxy()
    {
        if (backendProxy != null) {
            return backendProxy;
        }
        try {
            KeyStore keyStore = KeyStore.getInstance(directory.resolve("server.p12").toFile(), PASSWORD.toCharArray());
            KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagerFactory.init(keyStore, PASSWORD.toCharArray());
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagerFactory.getKeyManagers(), null, null);
            HttpsServer proxy = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            proxy.setHttpsConfigurator(new HttpsConfigurator(context));
            proxy.createContext("/", this::forwardToBackend);
            proxy.setExecutor(relayExecutor);
            proxy.start();
            backendProxy = proxy;
            return proxy;
        }
        catch (IOException | GeneralSecurityException e) {
            throw new RuntimeException(e);
        }
    }

    private void forwardToBackend(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            byte[] body = exchange.getRequestBody().readAllBytes();
            if (exchange.getRequestURI().getPath().equals("/api/transaction/load")) {
                loadsThroughProxy.incrementAndGet();
            }
            HttpURLConnection connection = (HttpURLConnection) URI.create(server.getBackendHttpUrl() + exchange.getRequestURI().getRawPath()).toURL().openConnection();
            connection.setRequestMethod(exchange.getRequestMethod());
            exchange.getRequestHeaders().forEach((name, values) -> {
                if (!name.equalsIgnoreCase("Host") && !name.equalsIgnoreCase("Content-Length") && !name.equalsIgnoreCase("Connection")) {
                    connection.setRequestProperty(name, values.getFirst());
                }
            });
            if (body.length > 0) {
                connection.setDoOutput(true);
                connection.getOutputStream().write(body);
            }
            int status = connection.getResponseCode();
            byte[] response;
            try (InputStream stream = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                response = stream == null ? new byte[0] : stream.readAllBytes();
            }
            exchange.sendResponseHeaders(status, response.length == 0 ? -1 : response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private String createStreamLoadCatalog(Map<String, String> truststoreProperties)
    {
        String catalog = "olap_" + randomNameSuffix();
        getQueryRunner().createCatalog(catalog, "olap_mysql", ImmutableMap.<String, String>builder()
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", server.getUsername())
                .put("olap.insert-mode", "STREAM_LOAD")
                .put("olap.stream-load.fe-urls", server.getFrontendHttpsUrl())
                .put("olap.stream-load.be-urls", "https://localhost:" + backendProxy().getAddress().getPort())
                .put("olap.stream-load.batch-size", "16kB")
                .put("olap.stream-load.max-retries", "0")
                .putAll(truststoreProperties)
                .buildOrThrow());
        return catalog;
    }

    /**
     * Every Stream Load request goes over HTTPS: to the frontend's own HTTPS port and to the backend through a proxy
     * that terminates TLS. The certificates are checked against the configured truststore.
     */
    @Test
    void testStreamLoadOverHttps()
    {
        String catalog = createStreamLoadCatalog(ImmutableMap.of(
                "olap.stream-load.truststore-path", directory.resolve("trusted.p12").toString(),
                "olap.stream-load.truststore-password", PASSWORD));
        String table = catalog + "." + schema + ".https_load";
        assertUpdate("CREATE TABLE " + table + " (custkey bigint, name varchar(25), comment varchar(4)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO " + table + " SELECT custkey, name, 'ok' FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM " + table)).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertThat(loadsThroughProxy.get()).isPositive();

        // a rejected row: the load fails, the transactions are aborted through the frontend, nothing stays
        assertThat(query("INSERT INTO " + table + " SELECT custkey, name, IF(custkey = 1500, 'üüüüüüüüü', 'no') FROM tpch.tiny.customer"))
                .failure().hasMessageContaining("Stream Load failed to load into");
        assertThat(query("SELECT count(*) FROM " + table + " WHERE comment = 'no'")).matches("VALUES BIGINT '0'");

        assertUpdate("CREATE TABLE " + table + "_copy AS SELECT * FROM " + table, 1500);
        assertThat(query("SELECT count(*) FROM " + table + "_copy")).matches("VALUES BIGINT '1500'");
        assertUpdate("DROP TABLE " + table + "_copy");
        assertUpdate("DROP TABLE " + table);
    }

    /**
     * Without a truststore the certificates are checked against the trust store of the JVM, which does not know
     * the test certificate; with a truststore that holds another certificate they are refused as well.
     */
    @Test
    void testStreamLoadRefusesUntrustedCertificate()
    {
        assertUpdate("CREATE TABLE https_refused (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        for (Map<String, String> truststoreProperties : List.of(
                ImmutableMap.<String, String>of(),
                ImmutableMap.of(
                        "olap.stream-load.truststore-path", directory.resolve("untrusted.p12").toString(),
                        "olap.stream-load.truststore-password", PASSWORD))) {
            String catalog = createStreamLoadCatalog(truststoreProperties);
            assertThat(query("INSERT INTO " + catalog + "." + schema + ".https_refused SELECT custkey, name FROM tpch.tiny.customer"))
                    .failure().hasMessageContaining("Stream Load request to https://").hasMessageContaining("unable to find valid certification path");
        }
        assertThat(query("SELECT count(*) FROM https_refused")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE https_refused");
    }

    @AfterAll
    void stopRelay()
            throws IOException
    {
        if (backendProxy != null) {
            backendProxy.stop(0);
        }
        relayExecutor.shutdownNow();
        if (relay != null) {
            relay.close();
        }
    }

    @Test
    void testTlsWithVerifiedCertificate()
    {
        String catalog = createCatalog("sslMode=VERIFY_IDENTITY" + truststore("trusted.p12"));
        String marker = "marker_" + randomNameSuffix();
        String table = catalog + "." + schema + ".tls_" + marker;

        assertUpdate("CREATE TABLE " + table + " (id bigint, name varchar(40)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO " + table + " SELECT nationkey, name FROM tpch.tiny.nation", 25);
        assertUpdate("INSERT INTO " + table + " VALUES (100, '" + marker + "')", 1);
        assertThat(query("SELECT id FROM " + table + " WHERE name = '" + marker + "'")).matches("VALUES BIGINT '100'").isFullyPushedDown();
        assertThat(query("SELECT count(*), sum(id) FROM " + table)).matches("VALUES (BIGINT '26', BIGINT '400')").isFullyPushedDown();
        assertUpdate("CREATE TABLE " + table + "_copy AS SELECT * FROM " + table, 26);
        assertUpdate("DROP TABLE " + table + "_copy");
        assertUpdate("DROP TABLE " + table);

        // the name of the table is in every statement and the marker in two of them
        assertThat(sentByConnector()).doesNotContain(marker);
    }

    /**
     * The same statements without TLS are readable in the record of the relay.
     */
    @Test
    void testWithoutTlsStatementsAreReadable()
    {
        String catalog = createCatalog("sslMode=DISABLED");
        String marker = "marker_" + randomNameSuffix();
        String table = catalog + "." + schema + ".plain_" + marker;

        assertUpdate("CREATE TABLE " + table + " (id bigint, name varchar(40)) WITH (distributed_by = ARRAY['id'])");
        assertUpdate("INSERT INTO " + table + " VALUES (100, '" + marker + "')", 1);
        assertThat(query("SELECT id FROM " + table + " WHERE name = '" + marker + "'")).matches("VALUES BIGINT '100'");
        assertUpdate("DROP TABLE " + table);

        assertThat(sentByConnector()).contains("plain_" + marker).contains("'" + marker + "'");
    }

    @Test
    void testCertificateOfAnotherAuthorityIsRefused()
    {
        String catalog = createCatalog("sslMode=VERIFY_CA" + truststore("untrusted.p12"));
        assertThat(query("SHOW TABLES FROM " + catalog + "." + schema)).failure().rootCause().hasMessageContaining("Path does not chain with any of the trust anchors");
    }

    /**
     * The driver's default asks for TLS and accepts any certificate. That encrypts, but it does not tell
     * the server from an impostor.
     */
    @Test
    void testTlsWithoutVerification()
    {
        String catalog = createCatalog("sslMode=REQUIRED");
        String marker = "marker_" + randomNameSuffix();
        assertThat(query("SELECT count(*) FROM " + catalog + "." + schema + ".tls_seed WHERE name = '" + marker + "'")).matches("VALUES BIGINT '0'");
        assertThat(sentByConnector()).doesNotContain(marker);
    }

    @Override
    protected void setUpTables()
    {
        onRemote("CREATE TABLE ${schema}.tls_seed (id BIGINT, name VARCHAR(40)) DISTRIBUTED BY HASH (id) BUCKETS 1 PROPERTIES ('replication_num' = '1')");
    }

    private String truststore(String file)
    {
        return "&trustCertificateKeyStoreUrl=" + directory.resolve(file).toUri() + "&trustCertificateKeyStoreType=PKCS12&trustCertificateKeyStorePassword=" + PASSWORD;
    }

    private String createCatalog(String urlParameters)
    {
        String catalog = "olap_" + randomNameSuffix();
        getQueryRunner().createCatalog(catalog, "olap_mysql", ImmutableMap.of(
                "connection-url", "jdbc:mysql://localhost:" + relay.getLocalPort() + "?" + urlParameters,
                "connection-user", server.getUsername()));
        return catalog;
    }

    private String sentByConnector()
    {
        synchronized (sentByConnector) {
            return sentByConnector.toString(ISO_8859_1);
        }
    }

    private void acceptConnections(String host, int port)
    {
        while (!relay.isClosed()) {
            try {
                Socket client = relay.accept();
                Socket target = new Socket(host, port);
                relayExecutor.execute(() -> copy(client, target, true));
                relayExecutor.execute(() -> copy(target, client, false));
            }
            catch (IOException e) {
                return;
            }
        }
    }

    private void copy(Socket from, Socket to, boolean record)
    {
        byte[] buffer = new byte[8192];
        try (from; to; InputStream input = from.getInputStream(); OutputStream output = to.getOutputStream()) {
            for (int length = input.read(buffer); length >= 0; length = input.read(buffer)) {
                if (record) {
                    synchronized (sentByConnector) {
                        sentByConnector.write(buffer, 0, length);
                    }
                }
                output.write(buffer, 0, length);
                output.flush();
            }
        }
        catch (IOException e) {
            // one side closed the connection
        }
    }

    private void keytool(String... arguments)
    {
        try {
            Process process = new ProcessBuilder(command(Path.of(System.getProperty("java.home"), "bin", "keytool").toString(), arguments))
                    .directory(directory.toFile())
                    .redirectErrorStream(true)
                    .start();
            String output = new String(process.getInputStream().readAllBytes(), ISO_8859_1);
            assertThat(process.waitFor()).describedAs(output).isZero();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static List<String> command(String first, String[] rest)
    {
        return ImmutableList.<String>builder().add(first).add(rest).build();
    }
}
