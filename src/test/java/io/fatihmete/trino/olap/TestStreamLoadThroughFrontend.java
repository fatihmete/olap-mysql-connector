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

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Stream Load with only {@code olap.stream-load.fe-urls} set, so that the backend comes from the redirects of the frontend.
 * <p>
 * The frontend of the test server redirects to an address inside its container. A proxy in front of it
 * rewrites those redirects to the backend address that is reachable from the test, and fails when data is sent to it.
 * <p>
 * For tables with certain names the proxy names a backend that does not work, which is how a lost backend looks
 * to the connector: see {@link #brokenBackend}. For others it fails commit requests the way a frontend that
 * goes away does: see {@link #failCommit}.
 */
class TestStreamLoadThroughFrontend
        extends BaseOlapMySqlTest
{
    private HttpServer proxy;
    // begins every transaction and then never answers the load
    private HttpServer hangingBackend;
    // passes everything on to the real backend, and keeps the answer to the first prepare request to itself
    private HttpServer forgetfulBackend;
    private final AtomicInteger prepares = new AtomicInteger();
    private final AtomicReference<String> lostAnswer = new AtomicReference<>();
    private int closedPort;
    private final Map<String, AtomicInteger> begins = new ConcurrentHashMap<>();
    private final Map<String, String> tablesOfLabels = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> commits = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> forwardedCommits = new ConcurrentHashMap<>();
    private final AtomicInteger hangingLoads = new AtomicInteger();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicInteger redirects = new AtomicInteger();
    private final AtomicInteger bodies = new AtomicInteger();

    @Override
    protected Map<String, String> connectorProperties()
    {
        try {
            proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            hangingBackend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            forgetfulBackend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
                closedPort = socket.getLocalPort();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        proxy.createContext("/", this::forward);
        proxy.setExecutor(Executors.newCachedThreadPool());
        proxy.start();
        hangingBackend.createContext("/", this::beginAndHang);
        hangingBackend.setExecutor(Executors.newCachedThreadPool());
        hangingBackend.start();
        forgetfulBackend.createContext("/", this::relayAndForgetPrepare);
        forgetfulBackend.setExecutor(Executors.newCachedThreadPool());
        forgetfulBackend.start();
        return ImmutableMap.<String, String>builder()
                .putAll(proxyProperties())
                .put("olap.stream-load.load-request-timeout", "5s")
                .buildOrThrow();
    }

    private Map<String, String> proxyProperties()
    {
        return ImmutableMap.of(
                "olap.insert-mode", "STREAM_LOAD",
                "olap.stream-load.fe-urls", "http://127.0.0.1:" + proxy.getAddress().getPort() + "/",
                "olap.stream-load.batch-size", "16kB");
    }

    /**
     * The backend that does not work which the proxy names for a transaction, if any. The name of the table decides:
     * {@code refused} and {@code hang} break the first transaction of the table, {@code always} breaks all of them.
     */
    private Optional<String> brokenBackend(HttpExchange exchange)
    {
        if (!isBegin(exchange)) {
            return Optional.empty();
        }
        String table = tableOf(exchange);
        int begin = begins.computeIfAbsent(table, _ -> new AtomicInteger()).getAndIncrement();
        if (table.contains("always") || (table.contains("refused") && begin == 0)) {
            return Optional.of("127.0.0.1:" + closedPort);
        }
        if (table.contains("lost") && begin == 0) {
            return Optional.of("127.0.0.1:" + forgetfulBackend.getAddress().getPort());
        }
        if (table.contains("hang") && begin == 0) {
            return Optional.of("127.0.0.1:" + hangingBackend.getAddress().getPort());
        }
        return Optional.empty();
    }

    /**
     * The request a frontend answers with the backend for a new transaction. A load is a single request on Doris.
     */
    private boolean isBegin(HttpExchange exchange)
    {
        String path = exchange.getRequestURI().getPath();
        return isDoris() ? path.endsWith("/_stream_load") : path.equals("/api/transaction/begin");
    }

    private boolean isCommit(HttpExchange exchange)
    {
        String path = exchange.getRequestURI().getPath();
        return isDoris()
                ? path.endsWith("/_stream_load_2pc") && "commit".equals(exchange.getRequestHeaders().getFirst("txn_operation"))
                : path.equals("/api/transaction/commit");
    }

    private boolean isLoad(HttpExchange exchange)
    {
        String path = exchange.getRequestURI().getPath();
        return isDoris() ? path.endsWith("/_stream_load") : path.equals("/api/transaction/load");
    }

    /**
     * The request after which a transaction is prepared.
     */
    private boolean isPrepare(HttpExchange exchange)
    {
        return isDoris() ? isLoad(exchange) : exchange.getRequestURI().getPath().equals("/api/transaction/prepare");
    }

    private String tableOf(HttpExchange exchange)
    {
        // Doris: /api/{database}/{table}/_stream_load
        return isDoris() ? exchange.getRequestURI().getPath().split("/")[3] : exchange.getRequestHeaders().getFirst("table");
    }

    private String commitPath()
    {
        return isDoris() ? "/_stream_load_2pc" : "/api/transaction/commit";
    }

    private void relayAndForgetPrepare(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            byte[] body = exchange.getRequestBody().readAllBytes();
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
            if (isCommit(exchange)) {
                // Doris: the transaction is committed; the connection is closed without an answer
                return;
            }
            if (isPrepare(exchange) && prepares.getAndIncrement() == 0) {
                // the transaction is prepared now, and the connector never learns it
                lostAnswer.set(new String(response, UTF_8));
                try {
                    stopped.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            exchange.sendResponseHeaders(status, response.length == 0 ? -1 : response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private void beginAndHang(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            exchange.getRequestBody().readAllBytes();
            if (isLoad(exchange)) {
                hangingLoads.incrementAndGet();
                try {
                    stopped.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            boolean begin = exchange.getRequestURI().getPath().equals("/api/transaction/begin");
            byte[] response = (begin ? "{\"Status\":\"OK\"}" : "{\"Status\":\"FAILED\",\"Message\":\"unknown transaction\"}").getBytes(UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
        }
    }

    @AfterAll
    void stopProxy()
    {
        stopped.countDown();
        if (proxy != null) {
            proxy.stop(0);
        }
        if (hangingBackend != null) {
            hangingBackend.stop(0);
        }
        if (forgetfulBackend != null) {
            forgetfulBackend.stop(0);
        }
    }

    private void forward(HttpExchange exchange)
            throws IOException
    {
        try (exchange) {
            if (exchange.getRequestBody().readAllBytes().length > 0) {
                bodies.incrementAndGet();
            }
            String label = exchange.getRequestHeaders().getFirst("label");
            if (label != null && isBegin(exchange)) {
                tablesOfLabels.put(label, tableOf(exchange));
            }
            CommitFailure commitFailure = isCommit(exchange) ? failCommit(label) : CommitFailure.NONE;
            if (commitFailure == CommitFailure.UNAVAILABLE) {
                exchange.sendResponseHeaders(503, -1);
                return;
            }
            HttpURLConnection connection = (HttpURLConnection) URI.create(server.getFrontendHttpUrl() + exchange.getRequestURI().getRawPath()).toURL().openConnection();
            connection.setRequestMethod(exchange.getRequestMethod());
            connection.setInstanceFollowRedirects(false);
            exchange.getRequestHeaders().forEach((name, values) -> {
                if (!name.equalsIgnoreCase("Host") && !name.equalsIgnoreCase("Content-Length") && !name.equalsIgnoreCase("Connection")) {
                    connection.setRequestProperty(name, values.getFirst());
                }
            });
            int status = connection.getResponseCode();
            if (status == 307) {
                redirects.incrementAndGet();
                // a frontend may put credentials in the address
                URI backend = URI.create(server.getBackendHttpUrl());
                String address = brokenBackend(exchange).orElse(backend.getHost() + ":" + backend.getPort());
                if (isCommit(exchange)) {
                    // the frontend of Doris leaves the commit to a backend
                    forwardedCommits.computeIfAbsent(tablesOfLabels.getOrDefault(label, ""), _ -> new AtomicInteger()).incrementAndGet();
                    if (commitFailure == CommitFailure.ANSWER_LOST) {
                        address = "127.0.0.1:" + forgetfulBackend.getAddress().getPort();
                    }
                }
                exchange.getResponseHeaders().add("Location", "http://root:@%s%s".formatted(address, exchange.getRequestURI().getRawPath()));
                exchange.sendResponseHeaders(307, -1);
                return;
            }
            byte[] response;
            try (InputStream stream = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                response = stream == null ? new byte[0] : stream.readAllBytes();
            }
            if (isCommit(exchange)) {
                forwardedCommits.computeIfAbsent(tablesOfLabels.getOrDefault(label, ""), _ -> new AtomicInteger()).incrementAndGet();
            }
            if (commitFailure == CommitFailure.ANSWER_LOST) {
                // the transaction is committed; the connection is closed without an answer
                return;
            }
            exchange.sendResponseHeaders(status, response.length == 0 ? -1 : response.length);
            exchange.getResponseBody().write(response);
        }
    }

    private enum CommitFailure
    {
        NONE,
        // the frontend does not take the request
        UNAVAILABLE,
        // the frontend commits and goes away before it answers
        ANSWER_LOST,
    }

    /**
     * How the commit of a transaction fails, by the name of its table: {@code commit_unavailable} and
     * {@code commit_lost} fail the first commit request of the table, {@code commit_down} fails all of them, and
     * {@code commit_partial} lets the first one through and fails all others.
     */
    private CommitFailure failCommit(String label)
    {
        String table = label == null ? null : tablesOfLabels.get(label);
        if (table == null) {
            return CommitFailure.NONE;
        }
        int commit = commits.computeIfAbsent(table, _ -> new AtomicInteger()).getAndIncrement();
        if (table.contains("commit_down") || (table.contains("commit_unavailable") && commit == 0) || (table.contains("commit_partial") && commit > 0)) {
            return CommitFailure.UNAVAILABLE;
        }
        if (table.contains("commit_lost") && commit == 0) {
            return CommitFailure.ANSWER_LOST;
        }
        return CommitFailure.NONE;
    }

    @Test
    void testInsertAndFailedInsert()
    {
        assertUpdate("CREATE TABLE sl_fe (custkey bigint, \"müşteri adı\" varchar(25), comment varchar(4)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO sl_fe SELECT custkey, name, 'ok' FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey), CAST(min(\"müşteri adı\") AS varchar) FROM sl_fe"))
                .matches("VALUES (BIGINT '1500', BIGINT '1500', VARCHAR 'Customer#000000001')");
        assertThat(redirects.get()).isPositive();

        // too long for the remote column in bytes
        assertThat(query("INSERT INTO sl_fe SELECT custkey, name, IF(custkey = 1500, 'üüüüüüüüü', 'no') FROM tpch.tiny.customer"))
                .failure().hasMessageContaining("Stream Load failed to load into");
        assertThat(query("SELECT count(*) FROM sl_fe WHERE comment = 'no'")).matches("VALUES BIGINT '0'");

        assertUpdate("CREATE TABLE sl_fe_copy AS SELECT * FROM sl_fe", 1500);
        assertThat(query("SELECT count(*) FROM sl_fe_copy")).matches("VALUES BIGINT '1500'");

        // data only ever goes to a backend
        assertThat(bodies.get()).isZero();
        assertUpdate("DROP TABLE sl_fe");
        assertUpdate("DROP TABLE sl_fe_copy");
    }

    /**
     * The first backend the frontend names refuses the connection. The batch is loaded again in a new transaction.
     */
    @Test
    void testRetryAfterRefusedConnection()
    {
        assertUpdate("CREATE TABLE sl_refused (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO sl_refused SELECT custkey, name FROM tpch.tiny.customer", 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_refused")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertThat(begins.get("sl_refused").get()).isGreaterThan(1);
        assertNoOpenTransactions();
        assertUpdate("DROP TABLE sl_refused");
    }

    /**
     * The first backend begins the transaction and then never answers the load, like a node that was lost.
     * The request is given up after {@code olap.stream-load.load-request-timeout} and the batch goes to another backend.
     */
    @Test
    void testRetryAfterLoadWithoutAnswer()
    {
        assertUpdate("CREATE TABLE sl_hang (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        long start = System.nanoTime();
        assertUpdate("INSERT INTO sl_hang SELECT custkey, name FROM tpch.tiny.customer", 1500);
        long seconds = SECONDS.convert(System.nanoTime() - start, NANOSECONDS);
        assertThat(hangingLoads.get()).isEqualTo(1);
        // the time limit of the load request, not the ten minutes of the transaction
        assertThat(seconds).isBetween(5L, 60L);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_hang")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertNoOpenTransactions();
        assertUpdate("DROP TABLE sl_hang");
    }

    /**
     * The answer to a prepare request is lost, so the transaction is prepared without the connector knowing it.
     * The batch is loaded again under another label; the first transaction must be aborted and never committed,
     * or its rows would be there twice.
     */
    @Test
    void testRetryAfterLostAnswerToPrepare()
    {
        assertUpdate("CREATE TABLE sl_lost (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO sl_lost SELECT custkey, name FROM tpch.tiny.customer", 1500);
        assertThat(lostAnswer.get()).contains("\"Status\"").containsIgnoringCase("OK");
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_lost")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertNoOpenTransactions();
        // still no duplicates once nothing is open any more
        assertThat(query("SELECT count(*) FROM sl_lost")).matches("VALUES BIGINT '1500'");
        assertUpdate("DROP TABLE sl_lost");
    }

    /**
     * The frontend does not take the first commit request. The commit is sent again.
     */
    @Test
    void testCommitRepeatedWhenFrontendIsUnavailable()
    {
        assertUpdate("CREATE TABLE sl_commit_unavailable (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO sl_commit_unavailable SELECT custkey, name FROM tpch.tiny.customer", 1500);
        assertThat(commits.get("sl_commit_unavailable").get()).isGreaterThan(forwardedCommits.get("sl_commit_unavailable").get());
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_commit_unavailable")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertNoOpenTransactions();
        assertUpdate("DROP TABLE sl_commit_unavailable");
    }

    /**
     * The frontend commits a transaction and goes away before it answers. The commit is sent again for a
     * transaction that is committed already, which must neither fail nor write the rows twice.
     */
    @Test
    void testCommitRepeatedWhenAnswerIsLost()
    {
        assertUpdate("CREATE TABLE sl_commit_lost (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertUpdate("INSERT INTO sl_commit_lost SELECT custkey, name FROM tpch.tiny.customer", 1500);
        // The transaction whose answer was lost reached the frontend twice on StarRocks. On Doris the connector looks
        // its state up instead, because a second commit is an error there
        assertThat(forwardedCommits.get("sl_commit_lost").get()).isEqualTo(commits.get("sl_commit_lost").get());
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_commit_lost")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertNoOpenTransactions();
        assertUpdate("DROP TABLE sl_commit_lost");
    }

    /**
     * No commit request gets through: the insert fails, nothing is visible, and the prepared transactions are aborted.
     */
    @Test
    void testFrontendDownForEveryCommit()
    {
        assertUpdate("CREATE TABLE sl_commit_down (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertThat(query("INSERT INTO sl_commit_down SELECT custkey, name FROM tpch.tiny.customer"))
                .failure().hasMessageContaining(commitPath() + " failed with HTTP status 503");
        assertThat(forwardedCommits.get("sl_commit_down")).isNull();
        assertNoOpenTransactions();
        assertThat(query("SELECT count(*) FROM sl_commit_down")).matches("VALUES BIGINT '0'");
        assertUpdate("DROP TABLE sl_commit_down");
    }

    /**
     * The frontend goes away after the first of several commits. The insert fails; the rows of the transaction that
     * was committed stay, and the other transactions are aborted. This is the documented limit of the default mode:
     * the commit of a statement is one request per load transaction.
     */
    @Test
    void testFrontendDownAfterFirstCommit()
    {
        assertUpdate("CREATE TABLE sl_commit_partial (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertThat(query("INSERT INTO sl_commit_partial SELECT custkey, name FROM tpch.tiny.customer"))
                .failure().hasMessageContaining(commitPath() + " failed with HTTP status 503");
        assertThat(forwardedCommits.get("sl_commit_partial").get()).isEqualTo(1);
        assertNoOpenTransactions();
        long rows = (long) computeScalar("SELECT count(*) FROM sl_commit_partial");
        assertThat(rows).isBetween(1L, 1499L);
        assertThat(query("SELECT count(DISTINCT custkey) FROM sl_commit_partial")).matches("VALUES BIGINT '" + rows + "'");
        assertUpdate("DROP TABLE sl_commit_partial");
    }

    /**
     * Every attempt fails: the insert fails and leaves nothing behind.
     */
    @Test
    void testRetriesExhausted()
    {
        assertUpdate("CREATE TABLE sl_always (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        assertThat(query("INSERT INTO sl_always SELECT custkey, name FROM tpch.tiny.customer"))
                .failure().hasMessageContaining("Stream Load request to http://127.0.0.1:" + closedPort);
        // the first attempt and one retry for every batch that was tried
        assertThat(begins.get("sl_always").get()).isGreaterThanOrEqualTo(2);
        assertThat(query("SELECT count(*) FROM sl_always")).matches("VALUES BIGINT '0'");
        assertNoOpenTransactions();
        assertUpdate("DROP TABLE sl_always");
    }

    /**
     * With {@code olap.stream-load.max-retries=0} the first failure fails the insert.
     */
    @Test
    void testNoRetry()
    {
        getQueryRunner().createCatalog("olap_no_retry", "olap_mysql", ImmutableMap.<String, String>builder()
                .put("olap.dialect", dialect().name())
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", server.getUsername())
                .putAll(proxyProperties())
                .put("olap.stream-load.max-retries", "0")
                .buildOrThrow());
        assertUpdate("CREATE TABLE sl_refused_no_retry (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        String insert = "INSERT INTO olap_no_retry." + schema + ".sl_refused_no_retry SELECT custkey, name FROM tpch.tiny.customer";
        assertThat(query(insert)).failure().hasMessageContaining("Stream Load request to http://127.0.0.1:" + closedPort);
        assertThat(query("SELECT count(*) FROM sl_refused_no_retry")).matches("VALUES BIGINT '0'");
        // only the first transaction of the table is broken
        assertUpdate(insert, 1500);
        assertThat(query("SELECT count(*) FROM sl_refused_no_retry")).matches("VALUES BIGINT '1500'");
        assertUpdate("DROP TABLE sl_refused_no_retry");
    }

    /**
     * The tests of this class run at the same time, so this waits until none of them has a transaction open.
     */
    private void assertNoOpenTransactions()
    {
        assertEventually(new Duration(2, MINUTES), () -> assertThat(openLoadTransactions("trino_")).isEmpty());
    }
}
