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
import io.trino.testing.QueryFailedException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * StarRocks refuses the password on its HTTP ports. A catalog has one password for SQL and HTTP, so with a wrong one
 * a statement fails before it gets there. Here the password is right for SQL, and a proxy in front of the frontend
 * and the backend replaces it from a certain request on, as if it was changed while the statement runs.
 */
class TestStreamLoadWrongPassword
        extends BaseOlapMySqlTest
{
    private static final String USER = "sl_password_user";
    private static final String PASSWORD = "right-secret";
    private static final String WRONG_PASSWORD = "wrong-secret";
    private static final String TRANSACTION = "/api/transaction/";

    @Override
    protected void setUpTables()
    {
        onRemote("DROP USER IF EXISTS " + USER);
        onRemote("CREATE USER " + USER + " IDENTIFIED BY '" + PASSWORD + "'");
        if (isDoris()) {
            onRemote("GRANT ALL ON ${schema}.* TO '" + USER + "'");
            return;
        }
        onRemote("GRANT ALL ON ALL TABLES IN DATABASE ${schema} TO USER " + USER);
        onRemote("GRANT ALL ON DATABASE ${schema} TO USER " + USER);
    }

    @Test
    void testRefusedAtBegin()
            throws Exception
    {
        assumeFalse(isDoris(), "A load is a single request on Doris");
        assertRefused("begin");
    }

    @Test
    void testRefusedAtLoad()
            throws Exception
    {
        assertRefused("load");
    }

    @Test
    void testRefusedAtPrepare()
            throws Exception
    {
        assumeFalse(isDoris(), "A load is a single request on Doris");
        assertRefused("prepare");
    }

    @Test
    void testRefusedAtCommit()
            throws Exception
    {
        assertRefused("commit");
    }

    @Test
    void testWrongPasswordOfTheCatalog()
    {
        Map<String, String> properties = catalogProperties(server.getFrontendHttpUrl(), server.getBackendHttpUrl(), WRONG_PASSWORD);
        Map<String, String> reconnecting = ImmutableMap.<String, String>builder().putAll(properties).put("mysql.auto-reconnect", "true").buildOrThrow();
        getQueryRunner().createCatalog("wrong_password", "olap_mysql", reconnecting);
        Throwable failure = catchThrowable(() -> getQueryRunner().execute("CREATE TABLE wrong_password." + schema + ".never AS SELECT 1 AS id"));
        // the driver tries three times and then only says why in the cause
        assertThat(failure).hasMessageContaining("Attempted reconnect 3 times").hasStackTraceContaining("Access denied for user '" + USER);
        assertThat(getStackTraceAsString(failure)).doesNotContain(WRONG_PASSWORD);

        getQueryRunner().createCatalog("wrong_password_no_reconnect", "olap_mysql", ImmutableMap.<String, String>builder().putAll(properties).put("mysql.auto-reconnect", "false").buildOrThrow());
        assertThat(query("SELECT * FROM wrong_password_no_reconnect." + schema + ".never")).failure().hasMessageContaining("Access denied for user '" + USER);
        assertThat(queryRemote("SHOW TABLES FROM ${schema} LIKE 'never'")).isEmpty();
    }

    private void assertRefused(String step)
            throws Exception
    {
        String table = "refused_at_" + step;
        assertUpdate("CREATE TABLE " + table + " (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        try (PasswordProxy frontend = new PasswordProxy(server.getFrontendHttpUrl(), step);
                PasswordProxy backend = new PasswordProxy(server.getBackendHttpUrl(), step)) {
            // the password is refused by both from the first request of the step on
            frontend.other = backend;
            backend.other = frontend;
            String catalog = "password_" + step;
            getQueryRunner().createCatalog(catalog, "olap_mysql", catalogProperties(frontend.uri(), backend.uri(), PASSWORD));
            String insert = "INSERT INTO " + catalog + "." + schema + "." + table + " SELECT custkey, name FROM tpch.tiny.customer";

            long start = System.nanoTime();
            Throwable failure = catchThrowable(() -> getQueryRunner().execute(insert));
            long seconds = SECONDS.convert(System.nanoTime() - start, NANOSECONDS);
            assertThat(failure).isInstanceOf(QueryFailedException.class);
            assertThat(failure.getMessage()).contains("Stream Load").containsIgnoringCase("access denied");
            assertThat(failure.getMessage()).doesNotContain(PASSWORD).doesNotContain(WRONG_PASSWORD);
            assertThat(failure.getMessage()).doesNotContain(Base64.getEncoder().encodeToString((USER + ":" + WRONG_PASSWORD).getBytes(UTF_8)));
            assertThat(seconds).isLessThan(30);
            assertThat(query("SELECT count(*) FROM " + table)).matches("VALUES BIGINT '0'");

            // a refusal is an answer: the request is not sent again. Two writers can get there at the same time
            assertThat((step.equals("commit") && !isDoris() ? frontend : backend).requests.get(step).get()).isLessThanOrEqualTo(8);
            if (step.equals("commit")) {
                // the abort was refused as well
                assertThat(openTransactions(failure)).isNotEmpty();
            }

            // the password is accepted again: what the statement left is aborted, and the statement works
            frontend.refuse = false;
            backend.refuse = false;
            assertEventually(new Duration(2, MINUTES), () -> assertThat(openTransactions(failure)).isEmpty());
            assertThat(query("SELECT count(*) FROM " + table)).matches("VALUES BIGINT '0'");
            assertUpdate(insert, 1500);
            assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM " + table)).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        }
        assertUpdate("DROP TABLE " + table);
    }

    private Map<String, String> catalogProperties(String frontend, String backend, String password)
    {
        return ImmutableMap.<String, String>builder()
                .put("olap.dialect", dialect().name())
                .put("connection-url", server.getJdbcUrl())
                .put("connection-user", USER)
                .put("connection-password", password)
                .put("olap.insert-mode", "STREAM_LOAD")
                .put("olap.stream-load.fe-urls", frontend)
                .put("olap.stream-load.be-urls", backend)
                .put("olap.stream-load.batch-size", "16kB")
                .buildOrThrow();
    }

    /**
     * The open load transactions of a query; the tests of this class run at the same time.
     */
    private List<String> openTransactions(Throwable failure)
    {
        String prefix = StreamLoadPageSink.labelPrefix(((QueryFailedException) failure).getQueryId().getId());
        return openLoadTransactions(prefix);
    }

    /**
     * Passes requests on, with a wrong password from the first request of the given step on.
     */
    private static class PasswordProxy
            implements AutoCloseable
    {
        private final HttpServer http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final String target;
        private final String step;
        private final Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        private volatile PasswordProxy other;
        private volatile boolean stepReached;
        private volatile boolean refuse = true;

        PasswordProxy(String target, String step)
                throws IOException
        {
            this.target = target;
            this.step = step;
            http.createContext("/", this::handle);
            http.setExecutor(executor);
            http.start();
        }

        /**
         * The part of a load a request belongs to: the last part of its path on StarRocks.
         */
        private static String stepOf(HttpExchange exchange)
        {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/_stream_load")) {
                return "load";
            }
            if (path.endsWith("/_stream_load_2pc")) {
                return exchange.getRequestHeaders().getFirst("txn_operation");
            }
            return path.startsWith(TRANSACTION) ? path.substring(TRANSACTION.length()) : path;
        }

        private void handle(HttpExchange exchange)
                throws IOException
        {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                String current = stepOf(exchange);
                requests.computeIfAbsent(current, _ -> new AtomicInteger()).incrementAndGet();
                if (current.equals(step)) {
                    stepReached = true;
                    other.stepReached = true;
                }
                HttpURLConnection connection = (HttpURLConnection) URI.create(target + exchange.getRequestURI().getRawPath()).toURL().openConnection();
                connection.setRequestMethod(exchange.getRequestMethod());
                connection.setInstanceFollowRedirects(false);
                exchange.getRequestHeaders().forEach((name, values) -> {
                    if (!name.equalsIgnoreCase("Host") && !name.equalsIgnoreCase("Content-Length") && !name.equalsIgnoreCase("Connection") && !name.equalsIgnoreCase("Authorization")) {
                        connection.setRequestProperty(name, values.getFirst());
                    }
                });
                String authorization = refuse && stepReached
                        ? "Basic " + Base64.getEncoder().encodeToString((USER + ":" + WRONG_PASSWORD).getBytes(UTF_8))
                        : exchange.getRequestHeaders().getFirst("Authorization");
                connection.setRequestProperty("Authorization", authorization);
                if (body.length > 0) {
                    connection.setDoOutput(true);
                    connection.getOutputStream().write(body);
                }
                int status = connection.getResponseCode();
                byte[] response;
                try (InputStream input = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                    response = input == null ? new byte[0] : input.readAllBytes();
                }
                if (connection.getHeaderField("Location") != null) {
                    exchange.getResponseHeaders().add("Location", connection.getHeaderField("Location"));
                }
                exchange.sendResponseHeaders(status, response.length == 0 ? -1 : response.length);
                exchange.getResponseBody().write(response);
            }
        }

        String uri()
        {
            return "http://127.0.0.1:" + http.getAddress().getPort();
        }

        @Override
        public void close()
        {
            http.stop(0);
            executor.shutdownNow();
        }
    }
}
