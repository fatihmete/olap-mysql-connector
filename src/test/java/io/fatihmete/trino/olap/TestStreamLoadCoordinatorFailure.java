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
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import io.trino.execution.TaskInfo;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.testing.DistributedQueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * What a statement leaves behind when the Trino coordinator dies while it commits the load transactions.
 * <p>
 * Trino runs in a process of its own, which is killed: closing a query runner would let it clean up, and a
 * coordinator that dies does not. A proxy in front of the frontend lets a given number of commit requests through
 * and holds the next one, which is when the process is killed. The query runner of this class is another Trino,
 * which looks at the result.
 * <p>
 * In some tests the process that is killed is only the coordinator, and its workers run in the process of the test,
 * where they stay alive.
 */
@Execution(SAME_THREAD) // every test starts another Trino
class TestStreamLoadCoordinatorFailure
        extends BaseOlapMySqlTest
{
    private static final String SOURCE = "SELECT custkey, name FROM tpch.tiny.customer";

    @Override
    protected Map<String, String> connectorProperties()
    {
        return streamLoadProperties();
    }

    /**
     * Nothing is committed: no row is visible, and running the statement again gives every row once.
     */
    @Test
    void testKilledBeforeFirstCommit()
            throws Exception
    {
        assertUpdate("CREATE TABLE sl_killed_before (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        runAndKill("INSERT INTO sl_killed_before " + SOURCE, 0, Map.of());

        List<String> leftOver = preparedTransactions();
        assertThat(leftOver).hasSizeGreaterThan(1);
        assertThat(query("SELECT count(*) FROM sl_killed_before")).matches("VALUES BIGINT '0'");

        // the left-over transactions are not in the way, and stay invisible
        assertUpdate("INSERT INTO sl_killed_before " + SOURCE, 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_killed_before")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertEqualsIgnoreOrder(preparedTransactions(), leftOver);

        abort(leftOver);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_killed_before")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        assertUpdate("DROP TABLE sl_killed_before");
    }

    /**
     * One of several transactions is committed: its rows are visible and stay, and nobody aborts the others. This is
     * the documented limit of the default mode.
     */
    @Test
    void testKilledAfterFirstCommit()
            throws Exception
    {
        assertUpdate("CREATE TABLE sl_killed_partial (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        runAndKill("INSERT INTO sl_killed_partial " + SOURCE, 1, Map.of());

        List<String> leftOver = preparedTransactions();
        assertThat(leftOver).isNotEmpty();
        long rows = (long) computeScalar("SELECT count(*) FROM sl_killed_partial");
        assertThat(rows).isBetween(1L, 1499L);
        assertThat(query("SELECT count(DISTINCT custkey) FROM sl_killed_partial")).matches("VALUES BIGINT '" + rows + "'");

        abort(leftOver);
        assertThat(query("SELECT count(*) FROM sl_killed_partial")).matches("VALUES BIGINT '" + rows + "'");
        assertUpdate("DROP TABLE sl_killed_partial");
    }

    /**
     * With {@code insert.non-transactional-insert.enabled=false} the loads go to a temporary table, so the target
     * table has no row of the statement, whatever was committed. The temporary table is left behind.
     */
    @Test
    void testKilledTransactionalInsert()
            throws Exception
    {
        assertUpdate("CREATE TABLE sl_killed_transactional (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        List<String> tablesBefore = remoteTables();
        runAndKill("INSERT INTO sl_killed_transactional " + SOURCE, 1, Map.of("insert.non-transactional-insert.enabled", "false"));

        assertThat(query("SELECT count(*) FROM sl_killed_transactional")).matches("VALUES BIGINT '0'");
        List<String> temporaryTables = remoteTables().stream().filter(table -> !tablesBefore.contains(table)).toList();
        assertThat(temporaryTables).singleElement().asString().startsWith("tmp_trino_");

        assertUpdate("INSERT INTO sl_killed_transactional " + SOURCE, 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_killed_transactional")).matches("VALUES (BIGINT '1500', BIGINT '1500')");

        abort(preparedTransactions());
        onRemote("DROP TABLE ${schema}." + temporaryTables.getFirst() + " FORCE");
        assertUpdate("DROP TABLE sl_killed_transactional");
    }

    /**
     * CREATE TABLE AS fills a temporary table and renames it at the end, also in the default mode: the new table
     * does not exist, whatever was committed. The temporary table is left behind.
     */
    @Test
    void testKilledCreateTableAsSelect()
            throws Exception
    {
        List<String> tablesBefore = remoteTables();
        runAndKill("CREATE TABLE sl_killed_ctas AS " + SOURCE, 1, Map.of());

        List<String> temporaryTables = remoteTables().stream().filter(table -> !tablesBefore.contains(table)).toList();
        assertThat(temporaryTables).singleElement().asString().startsWith("tmp_trino_");

        assertUpdate("CREATE TABLE sl_killed_ctas AS " + SOURCE, 1500);
        assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_killed_ctas")).matches("VALUES (BIGINT '1500', BIGINT '1500')");

        abort(preparedTransactions());
        onRemote("DROP TABLE ${schema}." + temporaryTables.getFirst() + " FORCE");
        assertUpdate("DROP TABLE sl_killed_ctas");
    }

    /**
     * Only the coordinator dies, after the first commit. The workers live on, notice that nobody asks for their
     * tasks any more, and must neither commit nor abort anything: what is committed stays, the rest stays invisible.
     */
    @Test
    void testCoordinatorKilledWhileWorkersLiveOn()
            throws Exception
    {
        assertUpdate("CREATE TABLE sl_workers_commit (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        try (Workers workers = new Workers()) {
            runAndKill("INSERT INTO sl_workers_commit " + SOURCE, 1, Map.of(), Optional.of(workers));

            List<String> leftOver = preparedTransactions();
            assertThat(leftOver).isNotEmpty();
            long rows = (long) computeScalar("SELECT count(*) FROM sl_workers_commit");
            assertThat(rows).isBetween(1L, 1499L);

            workers.awaitTasksAbandoned();
            assertEqualsIgnoreOrder(preparedTransactions(), leftOver);
            assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_workers_commit")).matches("VALUES (BIGINT '%1$s', BIGINT '%1$s')".formatted(rows));
            abort(leftOver);
        }
        assertUpdate("DROP TABLE sl_workers_commit");
    }

    /**
     * Only the coordinator dies, while a worker is in the middle of a load. The worker finishes that request and
     * can go on loading for a moment. Nobody commits, so no row may ever become visible.
     */
    @Test
    void testCoordinatorKilledWhileWorkersLoad()
            throws Exception
    {
        assertUpdate("CREATE TABLE sl_workers_load (custkey bigint, name varchar(25)) WITH (distributed_by = ARRAY['custkey'])");
        try (Workers workers = new Workers();
                HoldingProxy frontend = new HoldingProxy(server.getFrontendHttpUrl(), "/api/transaction/commit", Integer.MAX_VALUE);
                HoldingProxy backend = new HoldingProxy(server.getBackendHttpUrl(), "/api/transaction/load", 1)) {
            runAndKill(
                    "INSERT INTO sl_workers_load " + SOURCE,
                    backend,
                    Map.of("olap.stream-load.fe-urls", frontend.uri(), "olap.stream-load.be-urls", backend.uri()),
                    Optional.of(workers));
            // the worker gets its answer, with nobody left to report to
            backend.release();

            workers.awaitTasksAbandoned();
            // whatever is left is prepared or on its way to be aborted, and nothing is visible
            assertEventually(new Duration(1, MINUTES), this::preparedTransactions);
            assertThat(frontend.forwarded()).isZero();
            assertThat(query("SELECT count(*) FROM sl_workers_load")).matches("VALUES BIGINT '0'");

            // the statement can be run again
            assertUpdate("INSERT INTO sl_workers_load " + SOURCE, 1500);
            assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_workers_load")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
            abort(preparedTransactions());
            assertThat(query("SELECT count(*), count(DISTINCT custkey) FROM sl_workers_load")).matches("VALUES (BIGINT '1500', BIGINT '1500')");
        }
        assertUpdate("DROP TABLE sl_workers_load");
    }

    /**
     * Runs a statement in another Trino and kills that when it sends the commit request after the given number of them.
     */
    private void runAndKill(String sql, int commits, Map<String, String> properties)
            throws Exception
    {
        runAndKill(sql, commits, properties, Optional.empty());
    }

    private void runAndKill(String sql, int commits, Map<String, String> properties, Optional<Workers> workers)
            throws Exception
    {
        try (HoldingProxy proxy = new HoldingProxy(server.getFrontendHttpUrl(), "/api/transaction/commit", commits)) {
            runAndKill(sql, proxy, ImmutableMap.<String, String>builder().putAll(properties).put("olap.stream-load.fe-urls", proxy.uri()).buildOrThrow(), workers);
            assertThat(proxy.forwarded()).isEqualTo(commits);
            assertThat(proxy.otherRequests()).describedAs("requests other than commits, such as an abort").isZero();
        }
    }

    /**
     * Runs a statement in another Trino and kills that when the proxy holds a request.
     */
    private void runAndKill(String sql, HoldingProxy proxy, Map<String, String> properties, Optional<Workers> workers)
            throws Exception
    {
        Path output = Files.createTempFile("trino-to-be-killed", ".log");
        Path arguments = Files.createTempFile("trino-to-be-killed", ".args");
        Path address = Files.createTempFile("trino-to-be-killed", ".uri");
        try {
            Map<String, String> connectorProperties = new HashMap<>(OlapMySqlQueryRunner.connectorProperties(server));
            connectorProperties.putAll(streamLoadProperties());
            // several transactions for one statement
            connectorProperties.put("olap.stream-load.batch-size", "16kB");
            connectorProperties.putAll(properties);

            ImmutableList.Builder<String> command = ImmutableList.builder();
            ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                    .filter(argument -> !argument.startsWith("-Xm") && !argument.startsWith("-javaagent") && !argument.startsWith("-agentlib"))
                    .forEach(command::add);
            command.add("-Xmx2g", "-cp", System.getProperty("java.class.path"), TrinoToBeKilled.class.getName(), Integer.toString(workers.isPresent() ? Workers.COUNT : 0), address.toString(), schema, sql);
            connectorProperties.forEach((name, value) -> command.add(name + "=" + value));
            // the class path can be too long for a command line
            Files.write(arguments, command.build().stream()
                    .map(argument -> "\"" + argument.replace("\\", "\\\\").replace("\"", "\\\"") + "\"")
                    .toList());

            Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "@" + arguments)
                    .redirectErrorStream(true)
                    .redirectOutput(output.toFile())
                    .start();
            try {
                long deadline = System.nanoTime() + NANOSECONDS.convert(3, MINUTES);
                boolean workersStarted = workers.isEmpty();
                while (!proxy.awaitHeldRequest()) {
                    assertThat(process.isAlive() && System.nanoTime() < deadline)
                            .describedAs(() -> "Trino did not get to the request to hold:\n%s".formatted(tail(output.toFile())))
                            .isTrue();
                    if (!workersStarted && Files.readString(address).endsWith("\n")) {
                        workers.orElseThrow().start(Files.readString(address).strip());
                        workersStarted = true;
                    }
                }
            }
            finally {
                // SIGKILL: no shutdown hook runs
                process.destroyForcibly();
                assertThat(process.waitFor(30, SECONDS)).isTrue();
            }
        }
        finally {
            Files.deleteIfExists(output);
            Files.deleteIfExists(arguments);
            Files.deleteIfExists(address);
        }
    }

    private static String tail(File file)
    {
        try {
            String content = Files.readString(file.toPath());
            return content.substring(Math.max(0, content.length() - 5000));
        }
        catch (IOException e) {
            return e.toString();
        }
    }

    private List<String> remoteTables()
    {
        return queryRemote("SHOW TABLES FROM ${schema}").stream()
                .map(row -> (String) row.getFirst())
                .toList();
    }

    /**
     * The labels of the load transactions that are neither committed nor aborted, all of which have to be prepared.
     */
    private List<String> preparedTransactions()
    {
        List<List<Object>> transactions = queryRemote("SHOW PROC '/transactions/${schema}/running'").stream()
                .filter(row -> String.valueOf(row.get(1)).startsWith("trino_"))
                .toList();
        assertThat(transactions).allSatisfy(row -> assertThat(row).contains("PREPARED"));
        return transactions.stream()
                .map(row -> String.valueOf(row.get(1)))
                .toList();
    }

    /**
     * Aborts transactions by their label, which is what the documentation tells an administrator to do.
     */
    private void abort(List<String> labels)
            throws IOException
    {
        for (String label : labels) {
            HttpURLConnection connection = (HttpURLConnection) URI.create(server.getFrontendHttpUrl() + "/api/transaction/rollback").toURL().openConnection();
            connection.setRequestMethod("POST");
            connection.setRequestProperty("Authorization", "Basic " + Base64.getEncoder().encodeToString((server.getUsername() + ":").getBytes(UTF_8)));
            connection.setRequestProperty("label", label);
            connection.setRequestProperty("db", schema);
            try (InputStream input = connection.getInputStream()) {
                assertThat(new String(input.readAllBytes(), UTF_8)).contains("\"OK\"");
            }
        }
        assertThat(preparedTransactions()).isEmpty();
    }

    /**
     * The workers of a coordinator in another process.
     */
    private static class Workers
            implements AutoCloseable
    {
        private static final int COUNT = 2;
        private static final int CLIENT_TIMEOUT_SECONDS = 5;

        private final List<TestingTrinoServer> servers = new ArrayList<>();

        void start(String coordinator)
        {
            for (int i = 0; i < COUNT; i++) {
                TestingTrinoServer worker = TestingTrinoServer.builder()
                        .setCoordinator(false)
                        .setEnvironment(TrinoToBeKilled.ENVIRONMENT)
                        .setProperties(Map.of(
                                "discovery.uri", coordinator,
                                // after this time without a request for it, a task is abandoned; 2 minutes by default
                                "task.client.timeout", CLIENT_TIMEOUT_SECONDS + "s"))
                        .build();
                servers.add(worker);
                worker.installPlugin(new TpchPlugin());
                worker.installPlugin(new OlapMySqlPlugin());
            }
        }

        void awaitTasksAbandoned()
        {
            assertThat(servers).hasSize(COUNT);
            assertThat(tasks()).describedAs("tasks the workers took part with").isNotEmpty();
            assertEventually(new Duration(1, MINUTES), () -> assertThat(tasks()).allMatch(task -> task.taskStatus().state().isDone()));
        }

        private List<TaskInfo> tasks()
        {
            return servers.stream()
                    .flatMap(worker -> worker.getTaskManager().getAllTaskInfo().stream())
                    .toList();
        }

        @Override
        public void close()
                throws IOException
        {
            for (TestingTrinoServer worker : servers) {
                worker.close();
            }
        }
    }

    /**
     * Passes requests on, except for the one to the given path after the given number of them. That one is neither
     * passed on nor answered, unless it is released.
     */
    private static class HoldingProxy
            implements AutoCloseable
    {
        private final HttpServer http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final String target;
        private final String path;
        private final int requestsToForward;
        private final AtomicInteger requests = new AtomicInteger();
        private final AtomicInteger forwarded = new AtomicInteger();
        private final AtomicInteger otherRequests = new AtomicInteger();
        private final CountDownLatch held = new CountDownLatch(1);
        private final CountDownLatch finished = new CountDownLatch(1);
        private volatile boolean released;

        HoldingProxy(String target, String path, int requestsToForward)
                throws IOException
        {
            this.target = target;
            this.path = path;
            this.requestsToForward = requestsToForward;
            http.createContext("/", this::handle);
            http.setExecutor(executor);
            http.start();
        }

        private void handle(HttpExchange exchange)
                throws IOException
        {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                boolean counted = exchange.getRequestURI().getPath().equals(path);
                if (counted && requests.getAndIncrement() >= requestsToForward && !released) {
                    held.countDown();
                    try {
                        finished.await();
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (!released) {
                        return;
                    }
                }
                HttpURLConnection connection = (HttpURLConnection) URI.create(target + exchange.getRequestURI().getRawPath()).toURL().openConnection();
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
                try (InputStream input = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
                    response = input == null ? new byte[0] : input.readAllBytes();
                }
                (counted ? forwarded : otherRequests).incrementAndGet();
                exchange.sendResponseHeaders(status, response.length == 0 ? -1 : response.length);
                exchange.getResponseBody().write(response);
            }
        }

        /**
         * Passes the held requests on, and all others from now on.
         */
        void release()
        {
            released = true;
            finished.countDown();
        }

        String uri()
        {
            return "http://127.0.0.1:" + http.getAddress().getPort();
        }

        boolean awaitHeldRequest()
                throws InterruptedException
        {
            return held.await(200, MILLISECONDS);
        }

        int forwarded()
        {
            return forwarded.get();
        }

        int otherRequests()
        {
            return otherRequests.get();
        }

        @Override
        public void close()
        {
            finished.countDown();
            http.stop(0);
            executor.shutdownNow();
        }
    }

    /**
     * The process that is killed: a Trino that runs one statement. The arguments are the number of workers in other
     * processes, a file for the address of the coordinator, the schema, the statement and the properties of the catalog.
     */
    static final class TrinoToBeKilled
    {
        private static final String ENVIRONMENT = "coordinator_failure";

        private TrinoToBeKilled() {}

        public static void main(String[] args)
                throws Exception
        {
            Map<String, String> connectorProperties = new HashMap<>();
            for (int i = 4; i < args.length; i++) {
                int separator = args[i].indexOf('=');
                connectorProperties.put(args[i].substring(0, separator), args[i].substring(separator + 1));
            }
            int workers = Integer.parseInt(args[0]);
            try (DistributedQueryRunner queryRunner = OlapMySqlQueryRunner.builder(args[2], connectorProperties)
                    .setWorkerCount(0)
                    .setEnvironment(ENVIRONMENT)
                    .addCoordinatorProperty("node-scheduler.include-coordinator", Boolean.toString(workers == 0))
                    .build()) {
                if (workers > 0) {
                    Files.writeString(Path.of(args[1]), queryRunner.getCoordinator().getBaseUrl() + "\n");
                    while ((long) queryRunner.execute("SELECT count(*) FROM system.runtime.nodes WHERE state = 'active' AND NOT coordinator").getOnlyValue() < workers) {
                        Thread.sleep(200);
                    }
                }
                queryRunner.execute(args[3]);
            }
            finally {
                // only reached when the statement ends before it is killed, which the test reports
                System.exit(1);
            }
        }
    }
}
